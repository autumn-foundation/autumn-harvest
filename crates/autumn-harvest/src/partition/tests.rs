//! Unit tests of the partition module. None needs a database.

use super::catalog::compare_partitions;
use super::cohort::cohort_start;
use super::cohort::parse_cohort_width;
use super::cohort::parse_partition_bound;
use super::cohort::partition_name;
use super::config::EnableOptions;
use super::config::PartitionInfo;
use super::config::SweepOptions;
use super::constants::DEFAULT_COHORT_WIDTH_SECS;
use super::constants::DEFAULT_PARTITION;
use super::constants::LEGACY_PARTITION;
use super::constants::MAX_COHORT_WIDTH_SECS;
use super::constants::PARTITION_PREFIX;
use super::constants::not_the_append_only_guard_sql;
use super::create::ts_literal;
#[cfg(feature = "db")]
use super::drain::DRAIN_HEARTBEAT_GRACE;
#[cfg(feature = "db")]
use super::drain::DRAIN_HEARTBEAT_INTERVAL;
#[cfg(feature = "db")]
use super::drain::await_with_heartbeat;
use super::enable::enable_sql;
use super::maintain::MaintenanceOutcome;
use super::plan::migration_plan;
use super::plan::migration_plan_steps;
use super::sql::cohort_function_sql;
use super::sql::quote_ident;
use super::sql::truncate_ident;
#[cfg(feature = "db")]
use super::sweep::straggler_grace_elapsed;
use jiff::Timestamp;
#[cfg(feature = "db")]
use std::time::Duration;

#[cfg(feature = "db")]
#[test]
fn straggler_grace_elapsed_never_panics_on_a_huge_grace() {
    let upper = Timestamp::constant(1_700_000_000, 0);
    let now = upper + jiff::SignedDuration::from_secs(120);
    assert!(straggler_grace_elapsed(upper, Duration::from_secs(60), now));
    assert!(!straggler_grace_elapsed(
        upper,
        Duration::from_secs(600),
        now
    ));
    assert!(!straggler_grace_elapsed(
        upper,
        Duration::from_secs(400_000_000_000),
        now
    ));
    assert!(!straggler_grace_elapsed(
        upper,
        Duration::from_secs(i64::MAX as u64),
        now
    ));
}

/// Each layout path installs the entity projection trigger next to the
/// guard, and drops the old copy before the legacy table attaches (issue
/// #2259).
#[test]
fn every_layout_path_reinstalls_the_projection_trigger() {
    use crate::entity_state::{PROJECTION_TRIGGER, create_projection_trigger_sql};
    let create = create_projection_trigger_sql();
    let steps = migration_plan_steps(&EnableOptions::default(), Timestamp::now());
    let position = |needle: &str| {
        steps
            .iter()
            .position(|step| step.sql.contains(needle))
            .unwrap_or_else(|| panic!("no plan step holds {needle}"))
    };
    assert!(
        steps
            .iter()
            .any(|step| step.phase == 4 && step.sql == create)
    );
    let drop = format!("DROP TRIGGER IF EXISTS {PROJECTION_TRIGGER} ON {LEGACY_PARTITION}");
    assert!(position(&drop) < position("ALTER TABLE harvest_events ATTACH PARTITION"));

    let script = enable_sql(&EnableOptions::default());
    assert!(script.contains(&format!(
        "$harvest_projection_2259${create}$harvest_projection_2259$"
    )));
    let drop_in_script = script
        .find(&drop)
        .expect("the script drops the legacy copy");
    assert!(drop_in_script < script.rfind("ATTACH PARTITION").expect("attach"));

    let exempt = not_the_append_only_guard_sql();
    assert!(exempt.contains(PROJECTION_TRIGGER));
    assert!(exempt.contains(crate::append_only::GUARD_TRIGGER));
}

/// Each layout path installs the external outbox trigger next to the
/// guard, and drops the old copy before the legacy table attaches.
#[test]
fn every_layout_path_reinstalls_the_outbox_trigger() {
    use crate::external_outbox::{PROJECTION_TRIGGER, create_projection_trigger_sql};
    let create = create_projection_trigger_sql();
    let steps = migration_plan_steps(&EnableOptions::default(), Timestamp::now());
    let position = |needle: &str| {
        steps
            .iter()
            .position(|step| step.sql.contains(needle))
            .unwrap_or_else(|| panic!("no plan step holds {needle}"))
    };
    assert!(
        steps
            .iter()
            .any(|step| step.phase == 4 && step.sql == create)
    );
    let drop = format!("DROP TRIGGER IF EXISTS {PROJECTION_TRIGGER} ON {LEGACY_PARTITION}");
    assert!(position(&drop) < position("ALTER TABLE harvest_events ATTACH PARTITION"));

    let script = enable_sql(&EnableOptions::default());
    assert!(script.contains(&format!(
        "$harvest_outbox_projection${create}$harvest_outbox_projection$"
    )));
    let drop_in_script = script
        .find(&drop)
        .expect("the script drops the legacy copy");
    assert!(drop_in_script < script.rfind("ATTACH PARTITION").expect("attach"));

    assert!(not_the_append_only_guard_sql().contains(PROJECTION_TRIGGER));
}

#[test]
fn failed_reports_the_layout_as_unknown_not_unpartitioned() {
    // The owner-gap check, `ensure_partitions`, and
    // `sweep` inside `maintain_inner` can all fail AFTER its own
    // probe already confirmed the shard partitioned. The error that
    // propagates out carries no memory of that. A caller wrapping
    // it in `MaintenanceOutcome::failed` must not claim
    // `Some(false)`: that would misreport a confirmed-partitioned
    // shard as unpartitioned on any post-probe failure. `None` is
    // the honest answer when the layout at the point of failure is
    // not known.
    let outcome = MaintenanceOutcome::failed("boom".to_string());
    assert_eq!(
        outcome.partitioned, None,
        "a failure with no probe result of its own must report the layout \
         as unknown, not falsely claim unpartitioned; got {outcome:?}"
    );
}

#[test]
fn cohort_start_floors_to_the_width() {
    let ts = crate::time::utc_ymd_hms(2026, 8, 31, 17, 42, 9).unwrap();
    assert_eq!(
        cohort_start(ts, 86_400),
        crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap()
    );
    assert_eq!(
        cohort_start(ts, 3_600),
        crate::time::utc_ymd_hms(2026, 8, 31, 17, 0, 0).unwrap()
    );
}

#[test]
fn cohort_start_floors_downward_before_the_epoch() {
    // `/` truncates toward zero, which would round this UP into 1970-01-01
    // and route a pre-epoch execution's events to the wrong partition.
    // `div_euclid` is what makes this correct.
    let ts = crate::time::utc_ymd_hms(1969, 12, 31, 23, 0, 0).unwrap();
    assert_eq!(
        cohort_start(ts, 86_400),
        crate::time::utc_ymd_hms(1969, 12, 31, 0, 0, 0).unwrap()
    );
}

#[test]
fn cohort_start_is_idempotent() {
    let ts = crate::time::utc_ymd_hms(2026, 2, 14, 6, 30, 0).unwrap();
    let once = cohort_start(ts, 86_400);
    assert_eq!(cohort_start(once, 86_400), once);
}

#[test]
fn cohort_start_never_divides_by_zero() {
    // Defence in depth: `validate` rejects this long before it can reach
    // the database, but a panic here would take down a worker.
    let ts = crate::time::utc_ymd_hms(2026, 1, 1, 0, 0, 0).unwrap();
    assert_eq!(cohort_start(ts, 0), ts);
}

#[test]
fn partition_names_carry_their_cohort() {
    let name = partition_name(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap());
    assert_eq!(name, "harvest_events_p_20260831000000");
    assert!(name.starts_with(PARTITION_PREFIX));
}

#[test]
fn partition_names_are_distinct_at_second_granularity() {
    let a = partition_name(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap());
    let b = partition_name(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 1).unwrap());
    assert_ne!(a, b);
}

#[test]
fn the_cohort_function_bakes_in_the_width_and_round_trips() {
    for width in [60_i64, 3_600, 86_400, 604_800] {
        let sql = cohort_function_sql(width);
        assert!(sql.contains(&format!("/ {width}")), "{sql}");
        assert_eq!(
            parse_cohort_width(&sql),
            Some(width),
            "the deployed width must be readable back out of the function \
             body — it is the single source of truth the trigger uses"
        );
    }
}

#[test]
fn parse_cohort_width_rejects_an_unrecognised_body() {
    assert_eq!(parse_cohort_width("CREATE FUNCTION f() ..."), None);
    assert_eq!(
        parse_cohort_width("... epoch FROM $1) / 0) * 0 ..."),
        None,
        "a zero width must not be accepted: it would divide by zero"
    );
}

#[test]
fn partition_bounds_parse_from_postgres_expressions() {
    let (lo, hi, default) = parse_partition_bound(
        "FOR VALUES FROM ('2026-08-31 00:00:00+00') TO ('2026-09-01 00:00:00+00')",
    );
    assert!(!default);
    assert_eq!(
        lo,
        Some(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap())
    );
    assert_eq!(
        hi,
        Some(crate::time::utc_ymd_hms(2026, 9, 1, 0, 0, 0).unwrap())
    );
}

#[test]
fn the_legacy_partitions_minvalue_bound_parses_as_open() {
    let (lo, hi, default) =
        parse_partition_bound("FOR VALUES FROM (MINVALUE) TO ('2026-08-31 00:00:00+00')");
    assert!(!default);
    assert_eq!(lo, None, "MINVALUE is an open lower bound");
    assert_eq!(
        hi,
        Some(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap())
    );
}

#[test]
fn the_default_partition_is_recognised() {
    let (lo, hi, default) = parse_partition_bound("DEFAULT");
    assert!(default, "the DEFAULT partition must never be dropped");
    assert_eq!(lo, None);
    assert_eq!(hi, None);
}

#[test]
fn fractional_second_bounds_parse() {
    let (_, hi, _) =
        parse_partition_bound("FOR VALUES FROM (MINVALUE) TO ('2026-08-31 00:00:00.123456+00')");
    assert!(hi.is_some(), "a sub-second bound must still parse");
}

#[test]
fn enable_options_validate_the_cohort_width() {
    assert!(EnableOptions::default().validate().is_ok());
    assert!(
        EnableOptions {
            cohort_width_secs: 0,
            ..EnableOptions::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        EnableOptions {
            cohort_width_secs: MAX_COHORT_WIDTH_SECS + 1,
            ..EnableOptions::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        EnableOptions {
            lookahead_cohorts: 0,
            ..EnableOptions::default()
        }
        .validate()
        .is_err(),
        "a zero lookahead sends every append to the DEFAULT partition"
    );
}

#[test]
fn the_migration_plan_keeps_the_expensive_steps_out_of_the_lock_window() {
    let opts = EnableOptions::default();
    let now = Timestamp::now();
    let plan = migration_plan(&opts, now);
    let steps = migration_plan_steps(&opts, now);

    // The window is phase 4, located BY PHASE, not by the first `BEGIN;`
    // in the rendered text. Phases 2 and 3 open short bounded transactions
    // of their own: an invalid-index cleanup and the constraint add. A
    // test that assumed the first `BEGIN` was the window would assert
    // about one of those instead. It would pass or fail for unrelated
    // reasons.
    let window = steps
        .iter()
        .filter(|s| s.phase == 4)
        .map(|s| s.sql.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !window.contains("VALIDATE CONSTRAINT"),
        "the validation scan must happen BEFORE the exclusive window, or \
         the window becomes as long as a full table scan"
    );
    assert!(
        !window.contains("CREATE UNIQUE INDEX"),
        "index builds must happen CONCURRENTLY before the window"
    );
    assert!(
        plan.contains("CREATE UNIQUE INDEX CONCURRENTLY"),
        "and they must be built concurrently"
    );
    assert!(
        window.contains("lock_timeout"),
        "the window must be bounded: a conversion that cannot get the lock \
         must fail rather than stall every append behind it"
    );
    for step in &steps {
        assert!(
            !step.sql.contains("CREATE UNIQUE INDEX") || step.concurrent,
            "every index build in the plan must be concurrent, whatever \
             phase it lands in:\n{}",
            step.sql
        );
    }
    // Each transaction the plan opens has to close, or the operator's
    // session sits idle-in-transaction holding whatever it took.
    assert_eq!(
        steps.iter().filter(|s| s.sql == "BEGIN").count(),
        steps.iter().filter(|s| s.sql == "COMMIT").count(),
        "every BEGIN in the plan needs its COMMIT"
    );
}

#[test]
fn the_plan_builds_the_drop_gate_index_concurrently() {
    // It lives on `harvest_workflow_executions`, the busiest table in the
    // schema. A plain build holds SHARE for its duration. SHARE conflicts
    // with the ROW EXCLUSIVE that every insert, state update and retention
    // delete takes. So on the large tables this plan exists for, a
    // non-concurrent build is an outage.
    let step = migration_plan_steps(&EnableOptions::default(), Timestamp::now())
        .into_iter()
        .find(|s| s.sql.contains("idx_harvest_we_created_at") && s.sql.contains("CREATE INDEX"))
        .expect("the plan must build the drop gate's index");
    assert!(
        step.concurrent && step.sql.contains("CONCURRENTLY"),
        "{}",
        step.sql
    );
    assert_eq!(step.phase, 2, "and before the lock window, not inside it");
}

#[test]
fn the_migration_plan_tells_the_operator_to_recheck_the_cutover() {
    let plan = migration_plan(&EnableOptions::default(), Timestamp::now());
    assert!(
        plan.contains("Recheck the cutover"),
        "a cutover computed when the plan was generated can be stale by the \
         time step 4 runs; a pre-conversion execution created after that \
         point would tear its history across two partitions"
    );
}

#[test]
fn allow_incompatible_publications_narrows_the_phase_1_publication_guard() {
    // Issue #1270 item 7: `enable_partitioning` already honours the
    // override for this guard. The scripted large-table plan must too.
    // Otherwise an operator could use the override on `enable` but not
    // on `plan`, the only path large deployments are told to use. That
    // operator has done the supported thing: run the partitioned
    // layout on the subscriber too.
    let now = Timestamp::now();
    let default_steps = migration_plan_steps(&EnableOptions::default(), now);
    assert!(
        default_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_pub_958$")
                && s.sql.contains("pg_publication_tables")),
        "the broad guard, covering every publication mechanism, must be \
         present by default"
    );
    // The phase-4 cutover recheck of the same guard
    // needs the identical override. Otherwise an operator who
    // already accepted the risk at phase 1 would still have the
    // plan refuse hours later. That refusal would land at the lock
    // window, over the same publication.
    assert!(
        default_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_pub_cutover_958$")
                && s.sql.contains("pg_publication_tables")),
        "the phase-4 cutover recheck of the same broad guard must be \
         present by default"
    );

    let overridden_steps = migration_plan_steps(
        &EnableOptions {
            allow_incompatible_publications: true,
            ..EnableOptions::default()
        },
        now,
    );
    // An explicit `FOR TABLE harvest_events`
    // publication is pinned to that relation's OID, so it does not
    // follow the rename this plan performs at cutover. The override
    // is documented for a `FOR ALL TABLES` publication, which
    // resolves by name and so needs no such check. So the tag must
    // survive -- narrowed to `pg_publication_rel`, the catalog that
    // records only an EXPLICIT membership -- rather than vanish.
    assert!(
        overridden_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_pub_958$")
                && s.sql.contains("pg_publication_rel")
                && !s.sql.contains("pg_publication_tables")),
        "the override must narrow the guard to an explicit-membership \
         check, not omit it: an explicit publication does not follow \
         the rename this plan performs, so it cannot be waved through"
    );
    assert!(
        overridden_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_pub_cutover_958$")
                && s.sql.contains("pg_publication_rel")
                && !s.sql.contains("pg_publication_tables")),
        "the override must also narrow the phase-4 cutover recheck of \
         the same guard, not just phase 1's copy"
    );

    // Every other phase-1 guard (already-partitioned, row security) must
    // survive unchanged — the override is specific to the publication
    // check.
    assert!(
        overridden_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_relkind_958$")),
        "the already-partitioned guard is unrelated and must remain"
    );
    assert!(
        overridden_steps
            .iter()
            .any(|s| s.sql.contains("$harvest_rls_958$")),
        "the row-security guard is unrelated and must remain"
    );
}

/// The operator-run plan and the executed script must perform the same
/// conversion.
///
/// They are necessarily two texts. One is a transaction the engine runs.
/// The other is a numbered runbook a human follows. So they cannot share
/// an implementation. This pins the load-bearing statements to both. It is
/// not a hypothetical: the plan really did drift once, and every one of
/// these assertions is a bug it shipped with.
///
/// - A stale trigger function name (`harvest_events_stamp_cohort`, which no
///   longer exists): the plan would have failed outright at step 4.
/// - A missing `ALTER COLUMN cohort SET DEFAULT`: silent, and far worse.
///   Every new row would keep the `-infinity` sentinel and land in the
///   legacy partition forever. Nothing would ever become droppable, and
///   the operator would conclude partitioning does not work.
/// - Missing legacy PK/unique drops: `ATTACH PARTITION` fails with
///   "multiple primary keys ... are not allowed" *after* the operator has
///   already spent an hour on the CONCURRENTLY index builds.
#[test]
fn the_operator_plan_performs_the_same_conversion_as_the_executed_script() {
    let opts = EnableOptions::default();
    let plan = migration_plan(&opts, Timestamp::now());
    let script = enable_sql(&opts);

    for needle in [
        // The trigger must name the function that actually exists.
        "harvest_events_require_execution()",
        // Without this the cohort DEFAULT never becomes the live
        // expression and every append lands in the legacy partition.
        "ALTER COLUMN cohort SET DEFAULT harvest_event_cohort(clock_timestamp())",
        // ATTACH propagates the parent PK; the child may not keep its own.
        // The suffixed name below is a comment's illustrative example,
        // not a literal rename target. `bounded_rename_fn` computes and
        // disambiguates the real one at runtime. Only the bare,
        // built-in name it looks for is literal text in either plan.
        "harvest_events_pkey__pre958",
        "harvest_events_workflow_exec_id_event_id_key",
        // The FK whose cascade is the delete storm being eliminated.
        "harvest_events_workflow_exec_id_fkey",
        // The partitioned shape itself.
        "PARTITION BY RANGE (cohort)",
        "PRIMARY KEY (id, cohort)",
        "UNIQUE (workflow_exec_id, event_id, cohort)",
        // The catch-all that keeps an append from ever failing.
        DEFAULT_PARTITION,
    ] {
        assert!(
            script.contains(needle),
            "the executed script must contain `{needle}`"
        );
        assert!(
            plan.contains(needle),
            "the operator plan has drifted from the executed script: it is \
             missing `{needle}`. An operator following it would get a \
             different (or broken) layout from the one `harvest partition \
             enable` produces."
        );
    }

    assert!(
        !plan.contains("harvest_events_stamp_cohort"),
        "the plan must not reference the cohort-STAMPING trigger: Postgres \
         rejects a BEFORE ROW trigger that changes a partitioned row's \
         destination, and that function no longer exists"
    );
    assert!(
        !script.contains("harvest_events_stamp_cohort"),
        "nor may the executed script"
    );
}

/// The plan's cutover and the script's must be the same instant.
///
/// The script computes `harvest_event_cohort(now())` inside the database.
/// The plan bakes a literal in when it is printed. With different rules,
/// an operator following the plan would attach the legacy partition at a
/// boundary the engine does not agree with. That leaves either a gap (rows
/// with no partition) or an overlap (`ATTACH` fails).
#[test]
fn the_plans_cutover_is_the_current_cohort_boundary() {
    let now = crate::time::utc_ymd_hms(2026, 8, 31, 17, 42, 9).unwrap();
    let plan = migration_plan(&EnableOptions::default(), now);
    let expected = cohort_start(now, DEFAULT_COHORT_WIDTH_SECS);
    assert!(
        plan.contains(&crate::time::rfc3339(expected)),
        "the plan must attach legacy at the CURRENT cohort boundary \
         ({expected}), the same value `harvest_event_cohort(now())` \
         produces inside the script"
    );
}

#[test]
fn quote_ident_escapes_embedded_quotes() {
    assert_eq!(quote_ident("harvest_events"), "\"harvest_events\"");
    assert_eq!(quote_ident("odd\"name"), "\"odd\"\"name\"");
}

#[test]
fn truncate_ident_is_a_no_op_under_the_limit() {
    assert_eq!(truncate_ident("harvest_events", 63), "harvest_events");
    assert_eq!(truncate_ident("short", 5), "short");
}

#[test]
fn truncate_ident_shortens_at_a_char_boundary() {
    // Issue #1270 item 9: a name already at or near the 63-byte
    // identifier limit must be truncated. Otherwise Postgres silently
    // truncates it again (to the same value) once a suffix is appended.
    let long = "a".repeat(70);
    let truncated = truncate_ident(&long, 63);
    assert_eq!(truncated.len(), 63);

    // A multi-byte character must never be split — the result would not
    // be valid UTF-8, and quoting it would produce broken SQL.
    let multibyte = format!("{}{}", "a".repeat(62), 'é');
    let truncated = truncate_ident(&multibyte, 63);
    assert!(truncated.len() <= 63);
    assert!(std::str::from_utf8(truncated.as_bytes()).is_ok());
}

#[test]
fn timestamp_literals_cannot_contain_a_quote() {
    let lit = ts_literal(crate::time::utc_ymd_hms(2026, 8, 31, 0, 0, 0).unwrap());
    assert_eq!(
        lit.matches('\'').count(),
        2,
        "exactly the delimiters: {lit}"
    );
}

#[test]
fn sweep_defaults_issue_no_row_deletes() {
    assert!(
        SweepOptions::default().straggler_grace.is_none(),
        "the default configuration must never issue a row-level DELETE \
         against harvest_events — that is the strongest reading of AC3"
    );
    assert!(SweepOptions::default().max_drops > 0);
}

#[test]
fn the_default_partition_sorts_last_so_a_bounded_sweep_never_reaches_it() {
    let mut parts = [
        PartitionInfo {
            name: DEFAULT_PARTITION.to_string(),
            lower: None,
            upper: None,
            is_default: true,
        },
        PartitionInfo {
            name: "harvest_events_p_20260902000000".to_string(),
            lower: Some(crate::time::utc_ymd_hms(2026, 9, 2, 0, 0, 0).unwrap()),
            upper: Some(crate::time::utc_ymd_hms(2026, 9, 3, 0, 0, 0).unwrap()),
            is_default: false,
        },
        PartitionInfo {
            name: "harvest_events_p_20260901000000".to_string(),
            lower: Some(crate::time::utc_ymd_hms(2026, 9, 1, 0, 0, 0).unwrap()),
            upper: Some(crate::time::utc_ymd_hms(2026, 9, 2, 0, 0, 0).unwrap()),
            is_default: false,
        },
    ];
    parts.sort_by(compare_partitions);
    assert_eq!(parts[0].name, "harvest_events_p_20260901000000");
    assert!(parts[2].is_default, "DEFAULT sorts last");
}

// An unconditional timer tick has no notion of
// progress. A step that never returns would then tick forever, and
// the scanner could never age into `Stale`/`Wedged`. `start_paused`
// makes the tick count deterministic: under paused time, tokio
// fast-forwards through each sleep in turn rather than this test
// waiting out ten real minutes.
#[cfg(feature = "db")]
#[tokio::test(start_paused = true)]
async fn await_with_heartbeat_stops_ticking_past_the_grace_period() {
    use std::sync::atomic::{AtomicU32, Ordering};

    let ticks = AtomicU32::new(0);
    let mut tick = || {
        ticks.fetch_add(1, Ordering::Relaxed);
    };
    let mut progress: Option<&mut (dyn FnMut() + Send)> = Some(&mut tick);

    // Resolves well past the grace period, so every tick observed is
    // the heartbeat's own doing, not the query's.
    let query = async {
        tokio::time::sleep(DRAIN_HEARTBEAT_GRACE + DRAIN_HEARTBEAT_INTERVAL * 3).await;
        42
    };
    tokio::pin!(query);
    let result = await_with_heartbeat(query, &mut progress).await;

    assert_eq!(
        result, 42,
        "the underlying future's own result must still be returned"
    );
    let expected_ticks = DRAIN_HEARTBEAT_GRACE.as_secs() / DRAIN_HEARTBEAT_INTERVAL.as_secs();
    // `AtomicU32::load`, never `ticks.load(..)`: diesel's blanket
    // `RunQueryDsl` impl (see `.iter().find(...)`, above) shadows it in
    // this diesel-importing scope too.
    assert_eq!(
        u64::from(AtomicU32::load(&ticks, Ordering::Relaxed)),
        expected_ticks,
        "ticking must stop at the grace deadline, not continue for the \
         three-interval overrun"
    );
}
