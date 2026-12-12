#![cfg(feature = "db")]

//! Integration tests for the audit trail (issue #158).
//!
//! Spins up a real Postgres container, runs the full migration stack, and
//! exercises `autumn_harvest::audit` insert/list/filter behaviour.

use autumn_harvest::audit::{
    self, AuditFilters, OP_WORKFLOW_CANCEL, OP_WORKFLOW_START, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_SCHEDULE, TARGET_WORKFLOW,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_audit_log;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// ── test helpers ─────────────────────────────────────────────────────────────

async fn make_conn() -> (
    diesel_async::AsyncPgConnection,
    testcontainers::ContainerAsync<Postgres>,
) {
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut conn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("connect");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migration");
    (conn, container)
}

const fn succeeded_record<'a>(
    actor: &'a str,
    operation: &'a str,
    target_type: &'a str,
    target_id: Option<&'a str>,
) -> NewAuditRecord<'a> {
    NewAuditRecord {
        actor,
        operation,
        target_type,
        target_id,
        route_or_command: "/test/route",
        request_id: None,
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: None,
        source: "api",
    }
}

const fn failed_record<'a>(
    actor: &'a str,
    operation: &'a str,
    target_type: &'a str,
    error: &'a str,
) -> NewAuditRecord<'a> {
    NewAuditRecord {
        actor,
        operation,
        target_type,
        target_id: None,
        route_or_command: "/test/route",
        request_id: None,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some(error),
        shard_id: None,
        source: "api",
    }
}

// ── tests ─────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn insert_and_retrieve_audit_record() {
    let (mut conn, _c) = make_conn().await;

    let record = succeeded_record(
        "alice",
        OP_WORKFLOW_START,
        TARGET_WORKFLOW,
        Some("exec-123"),
    );
    let id = audit::insert_audit(&mut conn, &record)
        .await
        .expect("insert audit");

    let filters = AuditFilters {
        limit: 10,
        ..Default::default()
    };
    let rows = audit::list_audit(&mut conn, &filters)
        .await
        .expect("list audit");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, id);
    assert_eq!(rows[0].actor, "alice");
    assert_eq!(rows[0].operation, OP_WORKFLOW_START);
    assert_eq!(rows[0].target_type, TARGET_WORKFLOW);
    assert_eq!(rows[0].target_id.as_deref(), Some("exec-123"));
    assert_eq!(rows[0].status, STATUS_SUCCEEDED);
    assert!(rows[0].error_summary.is_none());
}

// ── issue #1408: `before` cursor and tied `occurred_at` rows ─────────────────

/// Three rows in one `insert_audit_batch` call share one DB-assigned
/// `occurred_at` (single `INSERT`, single `NOW()`), the same way PR #1407's
/// bulk-pause/resume UI actions do.
async fn insert_three_tied_rows(conn: &mut diesel_async::AsyncPgConnection) -> Vec<uuid::Uuid> {
    let records = [
        succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, Some("a")),
        succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, Some("b")),
        succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, Some("c")),
    ];
    audit::insert_audit_batch(conn, &records)
        .await
        .expect("batch insert")
}

#[tokio::test]
async fn audit_list_before_only_cursor_can_drop_a_tied_row() {
    let (mut conn, _c) = make_conn().await;
    let ids = insert_three_tied_rows(&mut conn).await;

    let first_page = audit::list_audit(
        &mut conn,
        &AuditFilters {
            limit: 2,
            ..Default::default()
        },
    )
    .await
    .expect("first page");
    assert_eq!(first_page.len(), 2);

    let last = first_page.last().expect("first page has rows");
    let second_page = audit::list_audit(
        &mut conn,
        &AuditFilters {
            before: Some(last.occurred_at),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("second page");

    // The legacy single-column cursor excludes every row tied with `last`'s
    // timestamp. All three rows share one timestamp here, so the second page
    // is empty and the unseen third row is gone for good. This pins the
    // known gap the `before_id` cursor below closes.
    assert!(
        second_page.is_empty(),
        "before-only cursor is expected to drop every row tied at the page boundary"
    );
    let seen: std::collections::HashSet<_> = first_page.iter().map(|r| r.id).collect();
    assert_eq!(
        seen.len(),
        2,
        "only the first page's two rows were ever seen"
    );
    assert_eq!(
        ids.len(),
        3,
        "one of the three inserted rows was never returned"
    );
}

#[tokio::test]
async fn audit_list_before_id_cursor_walks_every_tied_row_once() {
    let (mut conn, _c) = make_conn().await;
    let ids = insert_three_tied_rows(&mut conn).await;

    let first_page = audit::list_audit(
        &mut conn,
        &AuditFilters {
            limit: 2,
            ..Default::default()
        },
    )
    .await
    .expect("first page");
    assert_eq!(first_page.len(), 2);

    let last = first_page.last().expect("first page has rows");
    let second_page = audit::list_audit(
        &mut conn,
        &AuditFilters {
            before: Some(last.occurred_at),
            before_id: Some(last.id),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("second page");

    let mut seen: Vec<uuid::Uuid> = first_page
        .iter()
        .chain(second_page.iter())
        .map(|r| r.id)
        .collect();
    seen.sort();
    let mut expected = ids;
    expected.sort();
    assert_eq!(
        seen, expected,
        "the before_id cursor must walk every tied row exactly once"
    );
}

#[tokio::test]
async fn audit_list_before_id_alone_is_a_no_op() {
    let (mut conn, _c) = make_conn().await;
    let ids = insert_three_tied_rows(&mut conn).await;

    // `before_id` with no `before` applies no cursor filter at all (see the
    // doc comment on `AuditFilters::before_id`). This pins that choice so it
    // stays deliberate rather than a silent surprise.
    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            before_id: Some(ids[0]),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list with before_id alone");

    assert_eq!(rows.len(), 3, "before_id alone must not filter any row out");
}

#[tokio::test]
async fn audit_list_filter_by_actor() {
    let (mut conn, _c) = make_conn().await;

    audit::insert_audit(
        &mut conn,
        &succeeded_record("alice", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert alice");
    audit::insert_audit(
        &mut conn,
        &succeeded_record("bob", OP_WORKFLOW_CANCEL, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert bob");

    let alice_rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            actor: Some("alice".to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list alice");

    assert_eq!(alice_rows.len(), 1);
    assert_eq!(alice_rows[0].actor, "alice");
}

#[tokio::test]
async fn audit_list_filter_by_operation() {
    let (mut conn, _c) = make_conn().await;

    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert start");
    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_CANCEL, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert cancel");

    let start_rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            operation: Some(OP_WORKFLOW_START.to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list starts");

    assert_eq!(start_rows.len(), 1);
    assert_eq!(start_rows[0].operation, OP_WORKFLOW_START);
}

#[tokio::test]
async fn audit_list_filter_by_target_type() {
    let (mut conn, _c) = make_conn().await;

    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert workflow");
    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", "schedule.create", TARGET_SCHEDULE, None),
    )
    .await
    .expect("insert schedule");

    let schedule_rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            target_type: Some(TARGET_SCHEDULE.to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list schedules");

    assert_eq!(schedule_rows.len(), 1);
    assert_eq!(schedule_rows[0].target_type, TARGET_SCHEDULE);
}

#[tokio::test]
async fn audit_list_filter_by_status() {
    let (mut conn, _c) = make_conn().await;

    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert success");
    audit::insert_audit(
        &mut conn,
        &failed_record("ops", OP_WORKFLOW_CANCEL, TARGET_WORKFLOW, "not found"),
    )
    .await
    .expect("insert fail");

    let failed_rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            status: Some(STATUS_FAILED.to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list failed");

    assert_eq!(failed_rows.len(), 1);
    assert_eq!(failed_rows[0].status, STATUS_FAILED);
    assert_eq!(failed_rows[0].error_summary.as_deref(), Some("not found"));
}

#[tokio::test]
async fn audit_list_filter_by_target_id() {
    let (mut conn, _c) = make_conn().await;

    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, Some("exec-aaa")),
    )
    .await
    .expect("insert aaa");
    audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, Some("exec-bbb")),
    )
    .await
    .expect("insert bbb");

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            target_id: Some("exec-aaa".to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list by target_id");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target_id.as_deref(), Some("exec-aaa"));
}

#[tokio::test]
async fn audit_list_date_range_since() {
    let (mut conn, _c) = make_conn().await;

    let before = "2026-05-06T12:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed before timestamp");
    let midpoint = "2026-05-06T12:30:00Z"
        .parse::<Timestamp>()
        .expect("fixed midpoint timestamp");
    let after = "2026-05-06T13:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed after timestamp");

    let before_id = audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert before");

    let after_id = audit::insert_audit(
        &mut conn,
        &succeeded_record("ops", OP_WORKFLOW_CANCEL, TARGET_WORKFLOW, None),
    )
    .await
    .expect("insert after");

    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::id.eq(before_id)))
        .set(harvest_audit_log::occurred_at.eq(before.to_diesel()))
        .execute(&mut conn)
        .await
        .expect("pin before timestamp");
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::id.eq(after_id)))
        .set(harvest_audit_log::occurred_at.eq(after.to_diesel()))
        .execute(&mut conn)
        .await
        .expect("pin after timestamp");

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            since: Some(midpoint),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list since");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation, OP_WORKFLOW_CANCEL);
}

#[tokio::test]
async fn audit_list_ordered_by_occurred_at_desc() {
    let (mut conn, _c) = make_conn().await;

    for i in 0..3u32 {
        let op = match i {
            0 => OP_WORKFLOW_START,
            1 => OP_WORKFLOW_CANCEL,
            _ => "schedule.delete",
        };
        audit::insert_audit(
            &mut conn,
            &succeeded_record("ops", op, TARGET_WORKFLOW, None),
        )
        .await
        .expect("insert");
        // Ensure distinct timestamps.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list");

    assert_eq!(rows.len(), 3);
    for pair in rows.windows(2) {
        assert!(pair[0].occurred_at >= pair[1].occurred_at);
    }
    assert_eq!(rows[0].operation, "schedule.delete");
}

#[tokio::test]
async fn audit_list_respects_limit() {
    let (mut conn, _c) = make_conn().await;

    for _ in 0..5 {
        audit::insert_audit(
            &mut conn,
            &succeeded_record("ops", OP_WORKFLOW_START, TARGET_WORKFLOW, None),
        )
        .await
        .expect("insert");
    }

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            limit: 3,
            ..Default::default()
        },
    )
    .await
    .expect("list limited");

    assert_eq!(rows.len(), 3);
}

#[tokio::test]
async fn failed_audit_record_includes_error_summary() {
    let (mut conn, _c) = make_conn().await;

    let record = failed_record(
        "anonymous",
        OP_WORKFLOW_CANCEL,
        TARGET_WORKFLOW,
        "workflow not found: exec-xyz",
    );
    audit::insert_audit(&mut conn, &record)
        .await
        .expect("insert failed audit");

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            status: Some(STATUS_FAILED.to_string()),
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list");

    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].error_summary.as_deref(),
        Some("workflow not found: exec-xyz")
    );
    // error_summary should not be the full raw payload.
    let summary = rows[0].error_summary.as_deref().unwrap_or("");
    assert!(!summary.contains("input"));
}

#[tokio::test]
async fn audit_record_with_all_optional_fields() {
    let (mut conn, _c) = make_conn().await;

    let record = NewAuditRecord {
        actor: "ci-bot",
        operation: OP_WORKFLOW_START,
        target_type: TARGET_WORKFLOW,
        target_id: Some("exec-full"),
        route_or_command: "POST /workflows/my_wf/start",
        request_id: Some("req-abc-123"),
        idempotency_key: Some("idem-key-xyz"),
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: Some(0),
        source: "cli",
    };

    let id = audit::insert_audit(&mut conn, &record)
        .await
        .expect("insert full record");

    let rows = audit::list_audit(
        &mut conn,
        &AuditFilters {
            limit: 1,
            ..Default::default()
        },
    )
    .await
    .expect("list");

    assert_eq!(rows[0].id, id);
    assert_eq!(rows[0].actor, "ci-bot");
    assert_eq!(rows[0].request_id.as_deref(), Some("req-abc-123"));
    assert_eq!(rows[0].idempotency_key.as_deref(), Some("idem-key-xyz"));
    assert_eq!(rows[0].shard_id, Some(0));
    assert_eq!(rows[0].source, "cli");
}

// ── coverage guard: all mutation routes must be declared ─────────────────────

#[test]
fn audit_coverage_all_mutation_routes_declared() {
    // Every route in harvest_api_router must appear in ALL_MUTATION_ROUTES with
    // either Some(operation) (audited) or None (explicitly excluded). This test
    // catches routes added to the API without a matching declaration.
    //
    // The canonical manifest lives in `autumn_harvest::audit::ALL_MUTATION_ROUTES`.
    // When you add a new mutating route to `harvest_api_router`, add an entry to
    // that const — audited routes with `Some(OP_*)`, excluded routes with `None`.

    use autumn_harvest::audit::{ALL_MUTATION_ROUTES, AUDITED_OPERATIONS};

    // Every declared audited operation must exist in AUDITED_OPERATIONS.
    for (route, declared_op) in ALL_MUTATION_ROUTES {
        if let Some(op) = declared_op {
            assert!(
                AUDITED_OPERATIONS.contains(op),
                "Route '{route}' declares operation '{op}' not found in AUDITED_OPERATIONS"
            );
        }
    }

    // No duplicate route entries.
    let mut seen = std::collections::HashSet::new();
    for (route, _) in ALL_MUTATION_ROUTES {
        assert!(
            seen.insert(*route),
            "Duplicate route in ALL_MUTATION_ROUTES: {route}"
        );
    }

    // All known mutation routes (hard-coded expected set) must be present.
    let expected_mutations = [
        "POST /workflows/{workflow_name}/start",
        "POST /workflows/{workflow_name}/signal-with-start",
        "POST /workflows/{id}/cancel",
        "POST /workflows/{id}/reset",
        "POST /workflows/{id}/signal/{signal_name}",
        "POST /dags/{dag_name}/trigger",
        "PATCH /dags/{dag_name}",
        "POST /admin/schedules/workflow",
        "POST /admin/schedules/{id}/pause",
        "POST /admin/schedules/{id}/resume",
        "DELETE /admin/schedules/{id}",
        "POST /dead-letters/{id}/replay",
        "POST /dead-letters/replay",
        "POST /dead-letters/discard",
        "POST /batch-operations",
        "POST /admin/retention/run-now",
        "POST /activities/external/{token}/complete",
        "POST /activities/external/{token}/fail",
        // Issue #2972: the agent answer routes.
        "POST /workflows/{id}/agent-answers/approval/{signal_name}",
        "POST /workflows/{id}/agent-answers/authorization/{signal_name}",
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
        // Issue #3005: the demotion clear routes.
        "POST /workflows/{id}/agent-answers/demotion/{signal_name}",
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
        // Issue #3029: the reconcile answer routes.
        "POST /workflows/{id}/agent-answers/reconcile/{signal_name}",
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
        // Issue #3045: the undo answer routes.
        "POST /workflows/{id}/agent-answers/undo/{signal_name}",
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
        // Issue #3049: the post-terminal compensation route.
        "POST /workflows/{id}/agent-compensation",
    ];

    let declared_routes: std::collections::HashSet<&str> =
        ALL_MUTATION_ROUTES.iter().map(|(r, _)| *r).collect();

    for expected in &expected_mutations {
        assert!(
            declared_routes.contains(*expected),
            "Expected mutation route '{expected}' not found in ALL_MUTATION_ROUTES"
        );
    }

    // Every expected mutation must be audited (not excluded).
    for expected in &expected_mutations {
        let entry = ALL_MUTATION_ROUTES
            .iter()
            .find(|(r, _)| r == expected)
            .unwrap_or_else(|| panic!("missing route {expected}"));
        assert!(
            entry.1.is_some(),
            "Mutation route '{expected}' is declared as excluded (None) but should be audited"
        );
    }

    // Each answer route is audited under its own operation (issue #2972).
    for route in autumn_harvest::audit::AGENT_ANSWER_ROUTES {
        assert!(
            ALL_MUTATION_ROUTES.iter().any(|(r, op)| {
                *r == route && *op == Some(autumn_harvest::audit::OP_WORKFLOW_AGENT_ANSWER)
            }),
            "answer route '{route}' must be audited under workflow.agent_answer"
        );
    }
}
