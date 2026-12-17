//! The run-default override store of a SQLite app.
//!
//! These tests mirror the store tests of `run_defaults_db_tests.rs`,
//! `concurrency_override_db_tests.rs`, `quota_override_db_tests.rs` and
//! `retry_override_db_tests.rs` of the core crate. The control file holds
//! the overrides, as the default shard does on Postgres. Each change runs in
//! one writer turn, so a route can add its audit row to the same turn.

use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_harvest::quota::{QuotaLimits, QuotaLimitsPatch};
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::{
    MAX_CONCURRENCY_LIMIT, MAX_QUOTA_HISTORY_BYTES, MAX_RETRY_ATTEMPTS, MAX_RETRY_INTERVAL,
    MAX_RUN_DEFAULT, RunDefaultFields, RunDefaultOverride, RunDefaultPatch, RunDefaultsCache,
};
use autumn_harvest::workflow_retry::{RetryLimits, RetryLimitsPatch};
use autumn_harvest_sqlite::run_defaults;
use autumn_harvest_sqlite::{SqliteAuthStore, SqliteError, SqliteRuntime};
use tempfile::TempDir;

const WF: &str = "run_defaults_db_wf";

/// A Harvest file with its runtime open, as the plugin holds it.
struct ControlFile {
    _dir: TempDir,
    path: PathBuf,
    _runtime: SqliteRuntime,
}

fn control_file() -> ControlFile {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("control.harvest.db");
    let runtime = SqliteRuntime::open(&path).expect("open the runtime");
    ControlFile {
        _dir: dir,
        path,
        _runtime: runtime,
    }
}

/// Apply one change in one writer turn of a store on `path`.
fn write(
    db: &Path,
    workflow_name: &str,
    patch: RunDefaultPatch,
    clear: bool,
) -> Result<Option<RunDefaultOverride>, SqliteError> {
    let change = RunDefaultChange {
        workflow_name,
        patch,
        clear,
        actor: "ops",
        reason: Some("INC-1"),
    };
    SqliteAuthStore::open(db)
        .expect("open the store")
        .write_tx(|conn| run_defaults::write(conn, &change))
}

fn change(db: &Path, workflow_name: &str, patch: RunDefaultPatch) {
    write(db, workflow_name, patch, false).expect("update override");
}

/// The override of `workflow_name` that a second connection reads.
fn get(path: &Path, workflow_name: &str) -> Option<RunDefaultOverride> {
    let conn = rusqlite::Connection::open(path).expect("open");
    run_defaults::get_row(&conn, workflow_name).expect("read")
}

/// Run one raw statement on a second connection.
fn raw(path: &Path, sql: &str) -> rusqlite::Result<usize> {
    rusqlite::Connection::open(path)
        .expect("open")
        .execute(sql, [])
}

fn set_sla(secs: u64) -> RunDefaultPatch {
    RunDefaultPatch {
        sla: Some(Some(Duration::from_secs(secs))),
        ..RunDefaultPatch::default()
    }
}

fn set_chain(secs: u64) -> RunDefaultPatch {
    RunDefaultPatch {
        chain_execution_timeout: Some(Some(Duration::from_secs(secs))),
        ..RunDefaultPatch::default()
    }
}

fn set_limit(limit: u32) -> RunDefaultPatch {
    RunDefaultPatch {
        concurrency_limit: Some(Some(limit)),
        ..RunDefaultPatch::default()
    }
}

fn quota_patch(quota: QuotaLimitsPatch) -> RunDefaultPatch {
    RunDefaultPatch {
        quota,
        ..RunDefaultPatch::default()
    }
}

fn retry_patch(retry: RetryLimitsPatch) -> RunDefaultPatch {
    RunDefaultPatch {
        retry,
        ..RunDefaultPatch::default()
    }
}

/// Whether `error` is a refusal of the rules, with text that holds `needle`.
fn refused_with(error: &SqliteError, needle: &str) -> bool {
    matches!(error, SqliteError::InvalidRunDefault(text) if text.contains(needle))
}

/// A table CHECK refusal, as `SQLite` words it.
fn check_refusal(result: &rusqlite::Result<usize>) -> bool {
    matches!(result, Err(error) if error.to_string().contains("CHECK constraint failed"))
}

/// A patch merges over the stored override, and the last field deletes it.
#[test]
fn a_patch_merges_and_the_last_field_deletes_the_row() {
    let file = control_file();
    change(&file.path, WF, set_sla(300));
    change(
        &file.path,
        WF,
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            ..RunDefaultPatch::default()
        },
    );
    let stored = get(&file.path, WF).expect("row");
    assert_eq!(stored.fields.sla, Some(Duration::from_secs(300)));
    assert_eq!(
        stored.fields.execution_timeout,
        Some(Duration::from_secs(600))
    );
    assert_eq!(stored.reason.as_deref(), Some("INC-1"));
    assert_eq!(stored.updated_by, "ops");
    assert!(stored.updated_at >= stored.created_at);

    change(
        &file.path,
        WF,
        RunDefaultPatch {
            execution_timeout: Some(None),
            sla: Some(None),
            ..RunDefaultPatch::default()
        },
    );
    assert!(get(&file.path, WF).is_none());
}

/// Two first patches of the same type both land, field by field.
///
/// Neither finds a row. Each writer turn holds the write lock of the file
/// from its start, so the second one reads the row of the first.
#[test]
fn two_first_patches_of_one_type_both_land() {
    let file = control_file();
    let handles: Vec<_> = [
        set_sla(300),
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            ..RunDefaultPatch::default()
        },
    ]
    .into_iter()
    .map(|patch| {
        let path = file.path.clone();
        std::thread::spawn(move || change(&path, WF, patch))
    })
    .collect();
    for handle in handles {
        handle.join().expect("join");
    }
    let stored = get(&file.path, WF).expect("row");
    assert_eq!(stored.fields.sla, Some(Duration::from_secs(300)));
    assert_eq!(
        stored.fields.execution_timeout,
        Some(Duration::from_secs(600))
    );
}

/// A duration that a start cannot add to its start time is refused.
#[test]
fn a_duration_past_the_bound_is_refused() {
    let file = control_file();
    let error = write(
        &file.path,
        WF,
        set_sla(MAX_RUN_DEFAULT.as_secs() + 1),
        false,
    )
    .expect_err("past the bound is refused");
    assert!(refused_with(&error, "at most"), "{error}");
}

/// A zero duration is refused and writes nothing.
#[test]
fn a_zero_duration_is_refused() {
    let file = control_file();
    let error = write(&file.path, WF, set_sla(0), false).expect_err("zero is refused");
    assert!(refused_with(&error, "at least one second"), "{error}");
    assert!(get(&file.path, WF).is_none());
}

/// An override can set the chain cap alone. A patch of another field keeps
/// it, and clearing it deletes the row.
#[test]
fn a_chain_only_override_is_stored_and_cleared() {
    let file = control_file();
    change(&file.path, WF, set_chain(7_200));
    let stored = get(&file.path, WF).expect("a chain-only row is stored");
    assert_eq!(
        stored.fields.chain_execution_timeout,
        Some(Duration::from_hours(2))
    );
    assert_eq!(stored.fields.sla, None);
    assert_eq!(stored.fields.execution_timeout, None);

    change(&file.path, WF, set_sla(300));
    change(
        &file.path,
        WF,
        RunDefaultPatch {
            sla: Some(None),
            ..RunDefaultPatch::default()
        },
    );
    let stored = get(&file.path, WF).expect("the chain field keeps the row");
    assert_eq!(
        stored.fields.chain_execution_timeout,
        Some(Duration::from_hours(2))
    );

    let cache = RunDefaultsCache::new();
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    run_defaults::refresh(&cache, &conn).expect("load");
    assert_eq!(
        cache.apply_chain(WF, Some(Duration::from_mins(1))),
        Some(Duration::from_hours(2))
    );

    change(
        &file.path,
        WF,
        RunDefaultPatch {
            chain_execution_timeout: Some(None),
            ..RunDefaultPatch::default()
        },
    );
    assert!(get(&file.path, WF).is_none());
}

/// The chain cap takes the same bound as the other fields.
#[test]
fn a_chain_duration_out_of_bounds_is_refused() {
    let file = control_file();
    for (secs, message) in [
        (0, "at least one second"),
        (MAX_RUN_DEFAULT.as_secs() + 1, "at most"),
    ] {
        let error =
            write(&file.path, WF, set_chain(secs), false).expect_err("out of bounds is refused");
        assert!(refused_with(&error, "chain_execution_timeout"), "{error}");
        assert!(refused_with(&error, message), "{error}");
    }
    assert!(get(&file.path, WF).is_none());
}

/// The table refuses a zero chain cap, also from a writer that skips the
/// bound check.
#[test]
fn the_table_refuses_a_zero_chain_cap() {
    let file = control_file();
    let refused = raw(
        &file.path,
        "INSERT INTO harvest_run_default_overrides \
             (workflow_name, chain_execution_timeout_secs, updated_by, \
              created_at_us, updated_at_us) \
         VALUES ('run_defaults_db_wf', 0, 'ops', 0, 0)",
    );
    assert!(check_refusal(&refused), "{refused:?}");
}

/// A limit-only override round-trips, and its clear deletes the row.
#[test]
fn a_limit_only_override_round_trips_and_clears() {
    let file = control_file();
    change(&file.path, "limit_round_trip", set_limit(3));
    let stored = get(&file.path, "limit_round_trip").expect("stored");
    assert_eq!(stored.fields.concurrency_limit, Some(3));
    assert_eq!(stored.fields.sla, None);

    change(
        &file.path,
        "limit_round_trip",
        RunDefaultPatch {
            concurrency_limit: Some(None),
            ..RunDefaultPatch::default()
        },
    );
    assert!(
        get(&file.path, "limit_round_trip").is_none(),
        "a merge that sets no field deletes the row"
    );
}

/// The write refuses zero and a value past the `INTEGER` cap column of
/// Postgres.
#[test]
fn a_zero_or_oversized_limit_is_refused() {
    let file = control_file();
    let zero = write(&file.path, "limit_bounds", set_limit(0), false);
    assert!(zero.is_err(), "zero is refused");
    let over = write(
        &file.path,
        "limit_bounds",
        set_limit(MAX_CONCURRENCY_LIMIT + 1),
        false,
    );
    assert!(over.is_err(), "a value past i32::MAX is refused");
    change(&file.path, "limit_bounds", set_limit(MAX_CONCURRENCY_LIMIT));
    assert_eq!(
        get(&file.path, "limit_bounds")
            .expect("stored")
            .fields
            .concurrency_limit,
        Some(MAX_CONCURRENCY_LIMIT),
        "the bound itself is accepted"
    );
}

/// The table `CHECK` refuses a zero limit, so a direct write cannot store
/// one. It also refuses a limit past the Postgres `INTEGER` column.
#[test]
fn the_table_check_refuses_a_zero_limit() {
    let file = control_file();
    let insert = |name: &str, limit: i64| {
        format!(
            "INSERT INTO harvest_run_default_overrides \
             (workflow_name, concurrency_limit, updated_by, created_at_us, updated_at_us) \
             VALUES ('{name}', {limit}, 'ops', 0, 0)"
        )
    };
    raw(&file.path, &insert("check_limit_1", 1)).expect("a limit of one is stored");
    let zero = raw(&file.path, &insert("check_limit_0", 0));
    assert!(check_refusal(&zero), "{zero:?}");
    let over = raw(
        &file.path,
        &insert("check_limit_over", i64::from(i32::MAX) + 1),
    );
    assert!(check_refusal(&over), "{over:?}");
}

/// A quota-only override round-trips. A patch of one cap keeps the others,
/// and a clear deletes the row.
#[test]
fn a_quota_only_override_round_trips_and_clears() {
    let file = control_file();
    let name = "quota_ovr_store";
    let set = QuotaLimitsPatch {
        max_active_executions: Some(Some(2)),
        max_history_bytes: Some(Some(MAX_QUOTA_HISTORY_BYTES)),
        max_dead_letters: Some(Some(u32::MAX)),
    };
    let stored = write(&file.path, name, quota_patch(set), false)
        .expect("store")
        .expect("a row");
    let expected = QuotaLimits {
        max_active_executions: Some(2),
        max_history_bytes: Some(MAX_QUOTA_HISTORY_BYTES),
        max_dead_letters: Some(u32::MAX),
    };
    assert_eq!(stored.fields.quota, expected);
    assert_eq!(get(&file.path, name).expect("a row").fields.quota, expected);
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    assert!(
        run_defaults::load_rows(&conn)
            .expect("load all")
            .iter()
            .any(|o| o.workflow_name == name && o.fields.quota == expected)
    );

    let one = QuotaLimitsPatch {
        max_dead_letters: Some(None),
        ..QuotaLimitsPatch::default()
    };
    let stored = write(&file.path, name, quota_patch(one), false)
        .expect("change")
        .expect("a row");
    assert_eq!(stored.fields.quota.max_dead_letters, None);
    assert_eq!(stored.fields.quota.max_active_executions, Some(2));

    let cleared = write(&file.path, name, RunDefaultPatch::default(), true).expect("clear");
    assert_eq!(cleared, None);
    assert!(get(&file.path, name).is_none());
}

#[test]
fn a_zero_or_oversized_quota_cap_is_refused() {
    let file = control_file();
    let name = "quota_ovr_bounds";
    for patch in [
        QuotaLimitsPatch {
            max_active_executions: Some(Some(0)),
            ..QuotaLimitsPatch::default()
        },
        QuotaLimitsPatch {
            max_history_bytes: Some(Some(0)),
            ..QuotaLimitsPatch::default()
        },
        QuotaLimitsPatch {
            max_history_bytes: Some(Some(MAX_QUOTA_HISTORY_BYTES + 1)),
            ..QuotaLimitsPatch::default()
        },
        QuotaLimitsPatch {
            max_dead_letters: Some(Some(0)),
            ..QuotaLimitsPatch::default()
        },
    ] {
        let refused = write(&file.path, name, quota_patch(patch), false);
        assert!(
            matches!(refused, Err(SqliteError::InvalidRunDefault(_))),
            "{patch:?} is refused: {refused:?}"
        );
    }
    assert!(
        get(&file.path, name).is_none(),
        "a refused change stores nothing"
    );
}

#[test]
fn the_table_check_refuses_a_cap_that_the_engine_cannot_read() {
    let file = control_file();
    for column in [
        "quota_max_active_executions",
        "quota_max_history_bytes",
        "quota_max_dead_letters",
    ] {
        let insert = |name: &str, value: i64| {
            format!(
                "INSERT INTO harvest_run_default_overrides \
                 (workflow_name, {column}, updated_by, created_at_us, updated_at_us) \
                 VALUES ('{name}', {value}, 'ops', 0, 0)"
            )
        };
        let zero = raw(&file.path, &insert(&format!("{column}_zero"), 0));
        assert!(check_refusal(&zero), "{column} = 0 is refused: {zero:?}");
        if column != "quota_max_history_bytes" {
            // A count past `u32::MAX` would fail the load of every override.
            let over = raw(
                &file.path,
                &insert(&format!("{column}_over"), 4_294_967_296),
            );
            assert!(
                check_refusal(&over),
                "{column} past u32::MAX is refused: {over:?}"
            );
        }
        raw(&file.path, &insert(&format!("{column}_one"), 1))
            .unwrap_or_else(|e| panic!("a row that sets {column} alone is valid: {e}"));
    }
}

#[test]
fn the_store_round_trips_the_retry_fields() {
    let file = control_file();
    let name = "ro_store_round_trip";
    change(
        &file.path,
        name,
        retry_patch(RetryLimitsPatch {
            max_attempts: Some(Some(2)),
            initial_interval: Some(Some(Duration::from_millis(1_500))),
            max_interval: Some(Some(Duration::from_secs(90))),
        }),
    );
    let stored = get(&file.path, name).expect("a row");
    assert_eq!(
        stored.fields.retry,
        RetryLimits {
            max_attempts: Some(2),
            initial_interval: Some(Duration::from_millis(1_500)),
            max_interval: Some(Duration::from_secs(90)),
        }
    );
    assert_eq!(stored.reason.as_deref(), Some("INC-1"));

    change(
        &file.path,
        name,
        retry_patch(RetryLimitsPatch {
            initial_interval: Some(None),
            ..RetryLimitsPatch::default()
        }),
    );
    let stored = get(&file.path, name).expect("a row");
    assert_eq!(stored.fields.retry.max_attempts, Some(2));
    assert_eq!(stored.fields.retry.initial_interval, None);
    assert_eq!(
        stored.fields.retry.max_interval,
        Some(Duration::from_secs(90))
    );

    write(&file.path, name, RunDefaultPatch::default(), true).expect("clear");
    assert!(get(&file.path, name).is_none());
}

#[test]
fn the_write_refuses_a_retry_value_that_no_failure_can_use() {
    let file = control_file();
    let name = "ro_store_refusals";
    let too_long = MAX_RETRY_INTERVAL + Duration::from_millis(1);
    let attempts = |n| RetryLimitsPatch {
        max_attempts: Some(Some(n)),
        ..RetryLimitsPatch::default()
    };
    let cases = [
        ("zero attempts", attempts(0)),
        ("too many attempts", attempts(MAX_RETRY_ATTEMPTS + 1)),
        (
            "zero first delay",
            RetryLimitsPatch {
                initial_interval: Some(Some(Duration::ZERO)),
                ..RetryLimitsPatch::default()
            },
        ),
        (
            "sub-millisecond cap",
            RetryLimitsPatch {
                max_interval: Some(Some(Duration::from_micros(10))),
                ..RetryLimitsPatch::default()
            },
        ),
        (
            "a first delay past the start-delay limit",
            RetryLimitsPatch {
                initial_interval: Some(Some(too_long)),
                ..RetryLimitsPatch::default()
            },
        ),
        (
            "a cap past the start-delay limit",
            RetryLimitsPatch {
                max_interval: Some(Some(too_long)),
                ..RetryLimitsPatch::default()
            },
        ),
        (
            "a cap below the first delay",
            RetryLimitsPatch {
                initial_interval: Some(Some(Duration::from_secs(60))),
                max_interval: Some(Some(Duration::from_secs(10))),
                ..RetryLimitsPatch::default()
            },
        ),
    ];
    for (case, retry) in cases {
        let result = write(&file.path, name, retry_patch(retry), false);
        assert!(
            matches!(result, Err(SqliteError::InvalidRunDefault(_))),
            "{case}: {result:?}"
        );
    }
    change(
        &file.path,
        name,
        retry_patch(RetryLimitsPatch {
            max_interval: Some(Some(MAX_RETRY_INTERVAL)),
            ..RetryLimitsPatch::default()
        }),
    );

    // A merge can put the cap below the first delay too.
    change(
        &file.path,
        name,
        retry_patch(RetryLimitsPatch {
            max_interval: Some(Some(Duration::from_secs(10))),
            ..RetryLimitsPatch::default()
        }),
    );
    let merged = write(
        &file.path,
        name,
        retry_patch(RetryLimitsPatch {
            initial_interval: Some(Some(Duration::from_secs(60))),
            ..RetryLimitsPatch::default()
        }),
        false,
    );
    assert!(
        matches!(&merged, Err(error)
            if refused_with(error, "retry_max_interval_ms must be at least retry_initial_interval_ms")),
        "{merged:?}"
    );
    assert_eq!(
        get(&file.path, name)
            .expect("the refused merge keeps the row")
            .fields
            .retry
            .max_interval,
        Some(Duration::from_secs(10))
    );
}

#[test]
fn the_table_refuses_a_retry_row_that_the_engine_cannot_read() {
    let file = control_file();
    let past = MAX_RETRY_INTERVAL.as_millis() + 1;
    for (case, columns, values) in [
        ("zero attempts", "retry_max_attempts", "0".to_string()),
        (
            "attempts past the integer column",
            "retry_max_attempts",
            "2147483648".to_string(),
        ),
        (
            "zero first delay",
            "retry_initial_interval_ms",
            "0".to_string(),
        ),
        ("zero cap", "retry_max_interval_ms", "0".to_string()),
        (
            "a first delay past the limit",
            "retry_initial_interval_ms",
            past.to_string(),
        ),
        (
            "a cap past the limit",
            "retry_max_interval_ms",
            past.to_string(),
        ),
        (
            "a cap below the first delay",
            "retry_initial_interval_ms, retry_max_interval_ms",
            "60000, 1000".to_string(),
        ),
    ] {
        let result = raw(
            &file.path,
            &format!(
                "INSERT INTO harvest_run_default_overrides \
                 (workflow_name, {columns}, updated_by, created_at_us, updated_at_us) \
                 VALUES ('ro_table_check', {values}, 't', 0, 0)"
            ),
        );
        assert!(
            check_refusal(&result),
            "{case}: the table must refuse the row: {result:?}"
        );
    }
    raw(
        &file.path,
        "INSERT INTO harvest_run_default_overrides \
         (workflow_name, retry_max_attempts, updated_by, created_at_us, updated_at_us) \
         VALUES ('ro_table_check', 1, 't', 0, 0)",
    )
    .expect("a retry-only row");
}

/// The table refuses a row that sets no field, and a value of the wrong
/// type, as the Postgres column types do.
#[test]
fn the_table_refuses_an_empty_row_and_a_value_of_the_wrong_type() {
    let file = control_file();
    let empty = raw(
        &file.path,
        "INSERT INTO harvest_run_default_overrides \
         (workflow_name, updated_by, created_at_us, updated_at_us) \
         VALUES ('empty', 'ops', 0, 0)",
    );
    assert!(check_refusal(&empty), "{empty:?}");
    for value in ["'300'", "'abc'", "1.5"] {
        let typed = raw(
            &file.path,
            &format!(
                "INSERT INTO harvest_run_default_overrides \
                 (workflow_name, sla_secs, updated_by, created_at_us, updated_at_us) \
                 VALUES ('typed', {value}, 'ops', 0, 0)"
            ),
        );
        if value == "'300'" {
            // The INTEGER affinity stores a numeric text as an integer.
            typed.expect("a numeric text converts");
            raw(
                &file.path,
                "DELETE FROM harvest_run_default_overrides WHERE workflow_name = 'typed'",
            )
            .expect("clean up");
        } else {
            assert!(check_refusal(&typed), "{value}: {typed:?}");
        }
    }
}

/// A write with no open transaction opens its own writer turn.
#[test]
fn a_write_outside_a_transaction_commits_alone() {
    let file = control_file();
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    let change = RunDefaultChange {
        workflow_name: WF,
        patch: set_sla(300),
        clear: false,
        actor: "ops",
        reason: None,
    };
    let stored = run_defaults::write(&conn, &change)
        .expect("write")
        .expect("a row");
    assert!(conn.is_autocommit(), "the write closed its own turn");
    assert_eq!(stored.fields.sla, Some(Duration::from_secs(300)));
    assert_eq!(stored.reason, None);
    assert_eq!(get(&file.path, WF).expect("a row").fields, stored.fields);
}

/// A failed audit insert in the same writer turn rolls the change back. So
/// a change never lands without its audit row.
#[test]
fn a_failed_audit_insert_rolls_back_the_override_change() {
    let file = control_file();
    let store = SqliteAuthStore::open(&file.path).expect("open the store");
    let change = RunDefaultChange {
        workflow_name: WF,
        patch: set_sla(300),
        clear: false,
        actor: "ops",
        reason: None,
    };
    let result: Result<(), SqliteError> = store.write_tx(|conn| {
        run_defaults::write(conn, &change)?;
        conn.execute("INSERT INTO harvest_audit_log (id) VALUES ('x')", [])?;
        Ok(())
    });
    assert!(result.is_err(), "the audit insert fails");
    assert!(get(&file.path, WF).is_none(), "the change rolled back");
}

/// A refresh loads every row into the cache. A row that the engine cannot
/// read fails the load and keeps the last snapshot, as on Postgres.
#[test]
fn a_refresh_loads_every_row_and_a_failed_load_keeps_the_snapshot() {
    let file = control_file();
    change(&file.path, "a", set_limit(2));
    change(&file.path, "b", set_sla(60));
    let cache = RunDefaultsCache::new();
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    run_defaults::refresh(&cache, &conn).expect("load");
    assert_eq!(
        cache.get("a"),
        Some(RunDefaultFields {
            concurrency_limit: Some(2),
            ..RunDefaultFields::default()
        })
    );
    assert_eq!(
        cache.get("b").and_then(|fields| fields.sla),
        Some(Duration::from_mins(1))
    );

    conn.execute_batch("DROP TABLE harvest_run_default_overrides")
        .expect("drop the table");
    assert!(run_defaults::refresh(&cache, &conn).is_err());
    assert!(cache.get("a").is_some(), "a failed load keeps the snapshot");
}

/// A file that predates the table gains it on its next open.
#[test]
fn an_older_file_gains_the_table_on_open() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("old.harvest.db");
    drop(SqliteRuntime::open(&path).expect("open"));
    raw(&path, "DROP TABLE harvest_run_default_overrides").expect("drop the table");
    drop(SqliteRuntime::open(&path).expect("reopen"));
    change(&path, WF, set_sla(300));
    assert!(get(&path, WF).is_some());
}

const THREE_HOURS: Option<Duration> = Some(Duration::from_hours(3));

/// A recompute for an SLA that a newer change replaced stops, and moves
/// nothing. `a_superseded_recompute_stops` of `run_defaults_db_tests.rs` is
/// the Postgres twin.
#[test]
fn a_superseded_recompute_stops() {
    let file = control_file();
    change(&file.path, WF, set_sla(300));
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    let stale = run_defaults::recompute_in_flight_sla(
        &conn,
        None,
        WF,
        THREE_HOURS,
        Some(Duration::from_secs(600)),
    )
    .expect("recompute");
    assert!(stale.superseded);
    assert_eq!(stale.moved, 0);

    let current = run_defaults::recompute_in_flight_sla(
        &conn,
        None,
        WF,
        THREE_HOURS,
        Some(Duration::from_secs(300)),
    )
    .expect("recompute");
    assert!(!current.superseded);

    // With no override stored, the code value is the current one.
    change(
        &file.path,
        WF,
        RunDefaultPatch {
            sla: Some(None),
            ..RunDefaultPatch::default()
        },
    );
    let code = run_defaults::recompute_in_flight_sla(&conn, None, WF, THREE_HOURS, THREE_HOURS)
        .expect("recompute");
    assert!(!code.superseded);
}

/// A recompute on a tenant file reads the override of the control file, as
/// a Postgres shard reads the default shard.
#[test]
fn a_recompute_on_a_tenant_file_reads_the_control_file() {
    let control = control_file();
    let tenant = control_file();
    change(&control.path, WF, set_sla(300));
    let store = rusqlite::Connection::open(&control.path).expect("open the control file");
    let conn = rusqlite::Connection::open(&tenant.path).expect("open the tenant file");
    let stale = run_defaults::recompute_in_flight_sla(
        &conn,
        Some(&store),
        WF,
        THREE_HOURS,
        Some(Duration::from_secs(600)),
    )
    .expect("recompute");
    assert!(stale.superseded, "the control file holds a newer SLA");
    let current = run_defaults::recompute_in_flight_sla(
        &conn,
        Some(&store),
        WF,
        THREE_HOURS,
        Some(Duration::from_secs(300)),
    )
    .expect("recompute");
    assert!(!current.superseded);
    assert!(conn.is_autocommit(), "each batch closes its own turn");
}
