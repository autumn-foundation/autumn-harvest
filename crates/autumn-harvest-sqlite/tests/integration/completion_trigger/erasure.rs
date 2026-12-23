//! An erasure of a source reaches each completion-trigger target of it.
//!
//! A started fire copies the mapped source output into the target run. So
//! an erasure of the source also erases each terminal run of the target key
//! in the source tenant. A target that is not terminal, or under an active
//! hold, is a skip. A target whose erasure fails is a failure, and the
//! source still erases. The cascade follows a chain and stops on a cycle.
//!
//! Each test mirrors a test of `erasure_trigger_target_db_tests.rs` of the
//! core crate. The relayed twin is in [`super::outbox`].

use rusqlite::params;

use super::*;

/// The address that each source input of this file holds.
const PII: &str = "alice@example.com";

fn tombstone() -> Value {
    json!({ "_harvest_erased": true })
}

impl Fixture {
    /// The number of stored events of `exec` that hold [`PII`].
    fn pii_events_of(&self, exec: ExecutionId) -> i64 {
        self.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_events \
                 WHERE exec_id = ?1 AND event_json LIKE '%' || ?2 || '%'",
                params![exec.to_string(), PII],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// The stored input and output of the run `exec`.
    fn payloads_of(&self, exec: ExecutionId) -> (Value, Option<Value>) {
        let (input, output): (String, Option<String>) = self
            .raw()
            .query_row(
                "SELECT input_json, output_json FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        (
            serde_json::from_str(&input).unwrap(),
            output.map(|output| serde_json::from_str(&output).unwrap()),
        )
    }

    /// Send `go` to the run `exec` and drive it to its end.
    async fn finish_run(&mut self, exec: ExecutionId) {
        self.rt.send_signal(exec, "go", json!(null)).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }

    /// A passthrough trigger from `ct_source` to `ct_target`, a completed
    /// source with a [`PII`] input, and its target. The target is
    /// completed when `finish` is true. Returns `(trigger, source, target)`.
    async fn source_with_target(&mut self, finish: bool) -> (Uuid, ExecutionId, ExecutionId) {
        let trigger = self.trigger(
            "ct_source",
            "ct_target",
            COMPLETED,
            InputMapping::Passthrough,
        );
        let (source, state) = self.run("ct_source", json!({ "email": PII })).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let target = self
            .target(trigger, source)
            .expect("the target started")
            .exec;
        if finish {
            self.finish_run(target).await;
        }
        (trigger, source, target)
    }

    /// Check that each stored copy of [`PII`] of the run `exec` is gone.
    fn assert_erased(&self, exec: ExecutionId, label: &str) {
        let (input, output) = self.payloads_of(exec);
        assert_eq!(input, tombstone(), "{label}: the input is a tombstone");
        assert_eq!(
            output,
            Some(tombstone()),
            "{label}: the output is a tombstone"
        );
        assert_eq!(
            self.pii_events_of(exec),
            0,
            "{label}: no event keeps the PII"
        );
    }

    /// Check that the run `exec` keeps its [`PII`] input and events.
    fn assert_untouched(&self, exec: ExecutionId, label: &str) {
        assert_eq!(
            self.payloads_of(exec).0,
            json!({ "email": PII }),
            "{label}: the input is unchanged"
        );
        assert!(
            self.pii_events_of(exec) > 0,
            "{label}: the events are unchanged"
        );
    }

    /// Write the fires row of a started target, as a fire does.
    fn insert_started_fire(&self, source: ExecutionId, trigger: Uuid, target_name: &str) {
        self.raw()
            .execute(
                "INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, \
                   fired_at_us, target_shard, target_workflow_name) VALUES (?1, ?2, 0, 0, ?3)",
                params![source.to_string(), trigger.to_string(), target_name],
            )
            .unwrap();
    }
}

/// The ids of the erased trigger targets of `outcome`.
fn target_ids(outcome: &autumn_harvest::erase::EraseOutcome) -> Vec<String> {
    outcome
        .trigger_targets
        .iter()
        .map(|target| target.outcome.execution_id.clone())
        .collect()
}

/// Check that no node of `outcome` tombstoned a new field.
fn assert_nothing_new(outcome: &autumn_harvest::erase::EraseOutcome) {
    assert_eq!(outcome.fields_tombstoned, 0, "{outcome:?}");
    assert_eq!(outcome.events_scrubbed, 0, "{outcome:?}");
    for child in &outcome.children {
        assert_nothing_new(child);
    }
    for target in &outcome.trigger_targets {
        assert_nothing_new(&target.outcome);
    }
}

/// Mirrors `an_erasure_reaches_an_inline_trigger_target`.
#[tokio::test]
async fn an_erasure_reaches_the_inline_trigger_target() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(true).await;
    f.assert_untouched(target, "target before the erasure");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_targets.len(), 1, "{outcome:?}");
    assert_eq!(outcome.trigger_targets[0].trigger_id, trigger.to_string());
    assert_eq!(target_ids(&outcome), vec![target.to_string()]);
    f.assert_erased(source, "source");
    f.assert_erased(target, "target");
}

/// Mirrors `a_live_trigger_target_is_skipped_and_the_source_still_erases`.
#[tokio::test]
async fn a_live_trigger_target_is_skipped_and_the_source_still_erases() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(false).await;

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(f.payloads_of(source).0, tombstone());
    let skipped = serde_json::to_value(&outcome.skipped_trigger_targets).unwrap();
    assert_eq!(
        skipped,
        json!([{
            "trigger_id": trigger.to_string(),
            "execution_id": target.to_string(),
            "state": "RUNNING",
        }]),
        "{outcome:?}"
    );
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    f.assert_untouched(target, "live target");
}

/// Mirrors `a_held_trigger_target_is_skipped_with_the_hold_reason`.
#[tokio::test]
async fn a_held_trigger_target_is_skipped_with_the_hold_reason() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(true).await;
    f.rt.set_legal_hold(target, "case-7", None, "ops").unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.skipped_trigger_targets.len(), 1, "{outcome:?}");
    let skip = &outcome.skipped_trigger_targets[0];
    assert_eq!(skip.trigger_id, trigger.to_string());
    assert_eq!(skip.execution_id, target.to_string());
    assert_eq!(skip.state, "COMPLETED");
    assert_eq!(skip.reason.as_deref(), Some("legal hold (case-7)"));
    f.assert_untouched(target, "held target");
}

/// Mirrors
/// `a_trigger_target_whose_erasure_fails_is_a_failure_and_the_source_still_erases`.
#[tokio::test]
async fn a_trigger_target_whose_erasure_fails_is_a_failure_and_the_source_still_erases() {
    let mut f = Fixture::new();
    let (_trigger, source, target) = f.source_with_target(true).await;
    f.raw()
        .execute_batch(&format!(
            "CREATE TRIGGER fail_target BEFORE UPDATE ON harvest_executions \
             WHEN OLD.exec_id = '{target}' BEGIN SELECT RAISE(ABORT, 'boom'); END;"
        ))
        .unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(f.payloads_of(source).0, tombstone());
    assert!(
        outcome
            .failures
            .iter()
            .any(|failure| failure.execution_id == target.to_string()),
        "the failure names the target: {outcome:?}"
    );
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    f.assert_untouched(target, "failed target");
}

/// Mirrors `a_run_of_the_target_key_in_another_tenant_is_never_erased`.
#[tokio::test]
async fn a_run_of_the_target_key_in_another_tenant_is_never_erased() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source =
        f.rt.start_workflow_with_options(
            "ct_source",
            json!({ "email": PII }),
            StartOptions {
                tenant: Some("acme".to_string()),
                ..StartOptions::new()
            },
        )
        .unwrap()
        .exec_id;
    f.rt.run_until_blocked(source).await.unwrap();
    let target = f.target(trigger, source).expect("the target started");
    assert_eq!(target.tenant.as_deref(), Some("acme"));
    f.finish_run(target.exec).await;
    let foreign =
        f.rt.start_workflow_with_options(
            "ct_target",
            json!({ "email": PII }),
            StartOptions {
                tenant: Some("globex".to_string()),
                ..StartOptions::new().workflow_id("ct-globex")
            },
        )
        .unwrap()
        .exec_id;
    f.finish_run(foreign).await;
    // A start refuses a key that another tenant holds. The test moves the
    // finished globex run onto the target key by hand.
    f.raw()
        .execute(
            "UPDATE harvest_executions SET workflow_id = ?1 WHERE exec_id = ?2",
            rusqlite::params![
                format!("completion-trigger-{trigger}-{source}"),
                foreign.to_string()
            ],
        )
        .unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(
        target_ids(&outcome),
        vec![target.exec.to_string()],
        "{outcome:?}"
    );
    f.assert_erased(target.exec, "acme target");
    f.assert_untouched(foreign, "globex run");
    let text = serde_json::to_string(&outcome).unwrap();
    assert!(
        !text.contains(&foreign.to_string()),
        "the answer never names a run of another tenant: {text}"
    );
}

/// Mirrors `the_cascade_follows_a_chain_of_triggers`.
#[tokio::test]
async fn the_cascade_follows_a_chain_of_triggers() {
    let mut f = Fixture::new();
    let t2 = f.trigger(
        "ct_target",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (_t1, a, b) = f.source_with_target(true).await;
    let c = f
        .target(t2, b)
        .expect("the chain started its second target")
        .exec;
    f.finish_run(c).await;

    let outcome = f.rt.erase_workflow_payloads(a, "gdpr").unwrap();

    assert_eq!(target_ids(&outcome), vec![b.to_string()], "{outcome:?}");
    let nested = &outcome.trigger_targets[0].outcome;
    assert_eq!(target_ids(nested), vec![c.to_string()], "{outcome:?}");
    assert_eq!(nested.trigger_targets[0].trigger_id, t2.to_string());
    for (exec, label) in [(a, "a"), (b, "b"), (c, "c")] {
        f.assert_erased(exec, label);
    }
}

/// Mirrors `the_cascade_stops_on_a_cycle`.
#[tokio::test]
async fn the_cascade_stops_on_a_cycle() {
    let mut f = Fixture::new();
    let (a, _) = f.run("ct_source", json!({ "email": PII })).await;
    let (b, _) = f.run("ct_source", json!({ "email": PII })).await;
    let (t1, t2) = (Uuid::new_v4(), Uuid::new_v4());
    for (exec, id) in [
        (a, format!("completion-trigger-{t2}-{b}")),
        (b, format!("completion-trigger-{t1}-{a}")),
    ] {
        f.raw()
            .execute(
                "UPDATE harvest_executions SET workflow_id = ?2 WHERE exec_id = ?1",
                params![exec.to_string(), id],
            )
            .unwrap();
    }
    f.insert_started_fire(a, t1, "ct_source");
    f.insert_started_fire(b, t2, "ct_source");

    let outcome = f.rt.erase_workflow_payloads(a, "gdpr").unwrap();

    assert_eq!(target_ids(&outcome), vec![b.to_string()], "{outcome:?}");
    assert!(
        outcome.trigger_targets[0]
            .outcome
            .trigger_targets
            .is_empty(),
        "the source is not its own target: {outcome:?}"
    );
    f.assert_erased(a, "a");
    f.assert_erased(b, "b");
}

/// Mirrors `a_second_erasure_of_the_source_is_idempotent`.
#[tokio::test]
async fn a_second_erasure_of_the_source_is_idempotent() {
    let mut f = Fixture::new();
    let (_trigger, source, target) = f.source_with_target(true).await;

    let first = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();
    assert_eq!(target_ids(&first), vec![target.to_string()], "{first:?}");
    let again = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(target_ids(&again), target_ids(&first), "{again:?}");
    assert_nothing_new(&again);
    f.assert_erased(target, "target");
}

/// Mirrors `a_summarized_trigger_target_is_erased`. A purge keeps only a
/// summary of the source and of the target. The erasure takes the summary
/// path, and its cascade still reaches the summary of the target.
#[tokio::test]
async fn a_purged_trigger_target_is_erased() {
    let mut f = Fixture::new();
    let (_trigger, source, target) = f.source_with_target(true).await;
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(Duration::from_hours(24))
        .summary(autumn_harvest::retention::SummaryPolicy {
            capture_payload: true,
            ..autumn_harvest::retention::SummaryPolicy::for_days(30)
        });
    // The close time of a run is on the real clock, as in the retention
    // tests.
    let two_days_on = Timestamp::now() + jiff::SignedDuration::from_hours(48);
    f.rt.purge_with_as_of(two_days_on, &policy).unwrap();
    let summary_pii = |f: &Fixture| -> i64 {
        f.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_execution_summaries \
                 WHERE exec_id = ?1 AND (COALESCE(result, '') LIKE '%' || ?2 || '%' \
                   OR COALESCE(search_attrs, '') LIKE '%' || ?2 || '%')",
                params![target.to_string(), PII],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(summary_pii(&f), 1, "the purge keeps the target result");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert!(
        outcome.trigger_targets[0].outcome.summary_scrubbed,
        "{outcome:?}"
    );
    assert_eq!(summary_pii(&f), 0, "the target summary keeps no PII");
}

/// Run `sql` with the id of `source` bound to `?1`.
fn update_fire(f: &Fixture, sql: &str, source: ExecutionId) {
    f.raw().execute(sql, params![source.to_string()]).unwrap();
}

/// Mirrors `a_stale_outbox_row_does_not_hide_a_started_target`. One
/// transaction relays a row here, so the test writes the stale row by hand.
#[tokio::test]
async fn a_stale_outbox_row_does_not_hide_a_started_target() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(true).await;
    f.raw()
        .execute(
            "INSERT INTO harvest_completion_trigger_outbox (id, source_exec_id, trigger_id, \
               target_shard, target_workflow_name, target_workflow_id, target_input, \
               priority, max_workflow_input_bytes, created_at_us) \
             VALUES (?1, ?2, ?3, 0, 'ct_target', ?4, ?5, '\"normal\"', 1000000, 0)",
            params![
                Uuid::new_v4().to_string(),
                source.to_string(),
                trigger.to_string(),
                format!("completion-trigger-{trigger}-{source}"),
                json!({ "email": PII }).to_string()
            ],
        )
        .unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    f.assert_erased(target, "target behind a stale row");
}

/// Mirrors `a_later_erasure_reaches_the_target_of_a_fire_marked_source_erased`.
#[tokio::test]
async fn a_later_erasure_reaches_the_target_of_a_fire_marked_source_erased() {
    let mut f = Fixture::new();
    let (_trigger, source, target) = f.source_with_target(true).await;
    update_fire(
        &f,
        "UPDATE harvest_completion_trigger_fires SET outcome = 'source_erased' \
         WHERE source_exec_id = ?1",
        source,
    );

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    f.assert_erased(target, "target of a marked fire");
}

/// Mirrors `a_fire_from_before_the_target_columns_reaches_its_target`.
#[tokio::test]
async fn a_fire_from_before_the_target_columns_reaches_its_target() {
    let mut f = Fixture::new();
    let (_trigger, source, target) = f.source_with_target(true).await;
    update_fire(
        &f,
        "UPDATE harvest_completion_trigger_fires \
         SET target_workflow_name = NULL, target_shard = NULL WHERE source_exec_id = ?1",
        source,
    );

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    f.assert_erased(target, "target of a legacy fire");
}

/// Mirrors `a_fire_that_names_no_target_type_is_a_failure`.
#[tokio::test]
async fn a_fire_that_names_no_target_type_is_a_failure() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(true).await;
    update_fire(
        &f,
        "UPDATE harvest_completion_trigger_fires \
         SET target_workflow_name = NULL, target_shard = NULL WHERE source_exec_id = ?1",
        source,
    );
    f.raw()
        .execute(
            "DELETE FROM harvest_completion_triggers WHERE id = ?1",
            params![trigger.to_string()],
        )
        .unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(f.payloads_of(source).0, tombstone());
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    let key = format!("completion-trigger-{trigger}-{source}");
    assert!(failure.reason.contains(&key), "{}", failure.reason);
    f.assert_untouched(target, "target of an unnamed fire");
}

/// Mirrors `an_unlinked_run_of_a_summarized_source_is_a_failure`. A purge
/// keeps only a summary of the source. The live target then names another
/// start, as a continue-as-new successor does.
#[tokio::test]
async fn an_unlinked_run_of_a_summarized_source_is_a_failure() {
    let mut f = Fixture::new();
    let (trigger, source, target) = f.source_with_target(false).await;
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(Duration::from_hours(24))
        .summary(autumn_harvest::retention::SummaryPolicy {
            capture_payload: true,
            ..autumn_harvest::retention::SummaryPolicy::for_days(30)
        });
    let two_days_on = Timestamp::now() + jiff::SignedDuration::from_hours(48);
    f.rt.purge_with_as_of(two_days_on, &policy).unwrap();
    f.finish_run(target).await;
    f.raw()
        .execute(
            "UPDATE harvest_executions \
             SET start_source = 'continue_as_new', start_source_ref = ?2 WHERE exec_id = ?1",
            params![target.to_string(), Uuid::new_v4().to_string()],
        )
        .unwrap();

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    let key = format!("completion-trigger-{trigger}-{source}");
    assert!(failure.reason.contains(&key), "{}", failure.reason);
    assert!(
        !failure.reason.contains(&target.to_string()),
        "the failure names no run: {}",
        failure.reason
    );
    f.assert_untouched(target, "unlinked successor");
}
