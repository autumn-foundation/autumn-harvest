#![cfg(feature = "db")]
//! Core SQL coverage for the cross-shard lineage batch loaders (issue #621).
//!
//! The recursive lineage walk fans out level by level. So the per-level query
//! takes the WHOLE frontier at once (`parent_id = ANY($1)`), not one query per
//! parent. Otherwise a 200-node tree across 8 shards costs ~1600 round trips
//! and breaks the p95 < 500 ms success metric.
//!
//! Two helpers are covered:
//!
//! - [`load_workflow_children_batch`] — the frontier fetch. The order
//!   `started_at ASC, id ASC` makes a `max_nodes` truncation drop the same rows
//!   each time. A `limit` keeps a pathological fan-out out of memory.
//! - [`load_parents_with_children`] — the bounded existence probe. It lets the
//!   walk name exactly which leaf nodes have dropped subtrees, not every
//!   unexpanded leaf. Issue #621: "no silent cap — the dropped subtrees are
//!   named by their parent `execution_id`".
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a fresh testcontainers Postgres boots with
//! the full migration bundle.

use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::store::{
    AwaitMode, PendingCrossShardStartPage, WorkflowChildCursor, load_existing_execution_ids,
    load_parents_with_children, load_parents_with_pending_cross_shard_starts,
    load_pending_cross_shard_starts, load_pending_cross_shard_starts_page,
    load_workflow_children_batch, load_workflow_children_by_id,
};
use autumn_harvest::types::{ExecutionId, ShardId};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::{SignedDuration, Timestamp};
use jiff_diesel::ToDiesel;
use serde_json::json;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

struct InsertSpec<'a> {
    workflow_name: &'a str,
    workflow_id: &'a str,
    state: &'a str,
    parent_id: Option<ExecutionId>,
    parent_close_policy: Option<&'a str>,
    started_at_offset_secs: i64,
}

async fn insert(conn: &mut AsyncPgConnection, spec: InsertSpec<'_>) -> ExecutionId {
    use autumn_harvest::schema::harvest_workflow_executions as t;

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: spec.workflow_name,
        workflow_id: spec.workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: 0,
        input: json!({}).into(),
        parent_id: spec.parent_id.map(|id| id.as_uuid()),
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: spec.parent_close_policy.map(ToOwned::to_owned),
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(t::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert execution");

    let started_at = Timestamp::now() + SignedDuration::from_secs(spec.started_at_offset_secs);
    let completed_at = if spec.state == "RUNNING" {
        None
    } else {
        Some(started_at + SignedDuration::from_secs(1))
    };
    diesel::update(t::table.find(exec_id.as_uuid()))
        .set((
            t::state.eq(spec.state),
            t::started_at.eq(started_at.to_diesel()),
            t::completed_at.eq(completed_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("set state");
    exec_id
}

const fn child_of(parent: ExecutionId, workflow_id: &str, offset: i64) -> InsertSpec<'_> {
    InsertSpec {
        workflow_name: "child_wf",
        workflow_id,
        state: "RUNNING",
        parent_id: Some(parent),
        parent_close_policy: None,
        started_at_offset_secs: offset,
    }
}

const fn root_spec(workflow_id: &str) -> InsertSpec<'_> {
    InsertSpec {
        workflow_name: "root_wf",
        workflow_id,
        state: "RUNNING",
        parent_id: None,
        parent_close_policy: None,
        started_at_offset_secs: 0,
    }
}

/// The frontier fetch must accept MANY parents in one query. That batching
/// makes the recursive walk O(depth × shards), not O(nodes × shards).
#[tokio::test]
async fn batch_loader_returns_children_of_every_frontier_parent_in_one_query() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let a = insert(&mut conn, root_spec(&format!("a-{suffix}"))).await;
    let b = insert(&mut conn, root_spec(&format!("b-{suffix}"))).await;
    let a1 = insert(&mut conn, child_of(a, &format!("a1-{suffix}"), 1)).await;
    let b1 = insert(&mut conn, child_of(b, &format!("b1-{suffix}"), 2)).await;

    let rows = load_workflow_children_batch(&mut conn, &[a.as_uuid(), b.as_uuid()], 100)
        .await
        .expect("batch load");

    let ids: Vec<uuid::Uuid> = rows.iter().map(|r| r.exec_id.as_uuid()).collect();
    assert!(ids.contains(&a1.as_uuid()), "a's child must be returned");
    assert!(ids.contains(&b1.as_uuid()), "b's child must be returned");
    assert_eq!(ids.len(), 2, "exactly the two children, no extras");

    // Each row must carry its OWN parent so the flat rows can be nested.
    let a1_row = rows
        .iter()
        .find(|r| r.exec_id == a1)
        .expect("a1 row present");
    assert_eq!(a1_row.parent_id, Some(a), "row must name its parent");
    // AC: each node carries workflow_id (the business key), not just the name.
    assert_eq!(a1_row.workflow_id, format!("a1-{suffix}"));
    assert_eq!(a1_row.workflow_name, "child_wf");
    assert_eq!(a1_row.state, "RUNNING");
    assert_eq!(a1_row.shard_id, 0);
}

/// An empty frontier must not hit the database. The walk calls this once per
/// shard per level, and a level can be empty.
#[tokio::test]
async fn batch_loader_returns_empty_without_querying_for_empty_frontier() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let rows = load_workflow_children_batch(&mut conn, &[], 100)
        .await
        .expect("empty frontier");
    assert!(rows.is_empty());
}

/// Deterministic ordering is load-bearing: a `max_nodes` truncation must drop
/// the SAME rows on every call, so the tree an operator sees is stable across
/// retries.
#[tokio::test]
async fn batch_loader_orders_oldest_first_for_deterministic_truncation() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let parent = insert(&mut conn, root_spec(&format!("p-{suffix}"))).await;
    // Insert newest-first so insertion order cannot be mistaken for sort order.
    let newest = insert(&mut conn, child_of(parent, &format!("c3-{suffix}"), 30)).await;
    let oldest = insert(&mut conn, child_of(parent, &format!("c1-{suffix}"), 10)).await;
    let middle = insert(&mut conn, child_of(parent, &format!("c2-{suffix}"), 20)).await;

    let rows = load_workflow_children_batch(&mut conn, &[parent.as_uuid()], 100)
        .await
        .expect("load");
    let ids: Vec<ExecutionId> = rows.iter().map(|r| r.exec_id).collect();
    assert_eq!(ids, vec![oldest, middle, newest], "oldest-first ordering");

    // And the limit must cut from the TAIL of that deterministic order.
    let limited = load_workflow_children_batch(&mut conn, &[parent.as_uuid()], 2)
        .await
        .expect("load limited");
    let limited_ids: Vec<ExecutionId> = limited.iter().map(|r| r.exec_id).collect();
    assert_eq!(limited_ids, vec![oldest, middle], "limit keeps the oldest");
}

/// The spawn relationship (AC: "suspended-parent vs detached child + its
/// `parent_close_policy` when detached") must be readable straight off the row.
#[tokio::test]
async fn batch_loader_reports_await_mode_and_parent_close_policy() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let parent = insert(&mut conn, root_spec(&format!("p-{suffix}"))).await;
    let awaited = insert(&mut conn, child_of(parent, &format!("aw-{suffix}"), 1)).await;
    let detached = insert(
        &mut conn,
        InsertSpec {
            workflow_name: "child_wf",
            workflow_id: &format!("de-{suffix}"),
            state: "RUNNING",
            parent_id: Some(parent),
            parent_close_policy: Some("request_cancel"),
            started_at_offset_secs: 2,
        },
    )
    .await;

    let rows = load_workflow_children_batch(&mut conn, &[parent.as_uuid()], 100)
        .await
        .expect("load");

    let aw = rows.iter().find(|r| r.exec_id == awaited).expect("awaited");
    assert_eq!(aw.await_mode, AwaitMode::Awaited);
    assert!(aw.parent_close_policy.is_none());

    let de = rows
        .iter()
        .find(|r| r.exec_id == detached)
        .expect("detached");
    assert_eq!(de.await_mode, AwaitMode::Detached);
    assert!(
        de.parent_close_policy.is_some(),
        "detached child must surface its parent-close policy"
    );
}

/// The existence probe answers "which of these leaves have children?".
/// A `max_depth`/`max_nodes` truncation then names ONLY parents whose subtrees
/// were dropped, never a childless leaf. A false positive sends an operator
/// after a subtree that does not exist.
#[tokio::test]
async fn existence_probe_names_only_parents_that_actually_have_children() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let has_kids = insert(&mut conn, root_spec(&format!("hk-{suffix}"))).await;
    let childless = insert(&mut conn, root_spec(&format!("cl-{suffix}"))).await;
    insert(&mut conn, child_of(has_kids, &format!("k-{suffix}"), 1)).await;

    let parents = load_parents_with_children(&mut conn, &[has_kids.as_uuid(), childless.as_uuid()])
        .await
        .expect("probe");

    assert!(
        parents.contains(&has_kids.as_uuid()),
        "a parent with children must be named"
    );
    assert!(
        !parents.contains(&childless.as_uuid()),
        "a childless leaf must NOT be named as a dropped subtree"
    );
}

/// The probe must be DISTINCT: a parent with 500 children yields one id, not
/// 500. So the list of dropped subtrees stays bounded by frontier size.
#[tokio::test]
async fn existence_probe_is_distinct_per_parent() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let parent = insert(&mut conn, root_spec(&format!("p-{suffix}"))).await;
    for i in 0..5 {
        insert(&mut conn, child_of(parent, &format!("c{i}-{suffix}"), i)).await;
    }

    let parents = load_parents_with_children(&mut conn, &[parent.as_uuid()])
        .await
        .expect("probe");
    assert_eq!(
        parents.iter().filter(|p| **p == parent.as_uuid()).count(),
        1,
        "one id per parent regardless of child count"
    );
}

#[tokio::test]
async fn existence_probe_returns_empty_for_empty_input() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let parents = load_parents_with_children(&mut conn, &[])
        .await
        .expect("probe");
    assert_eq!(parents, [] as [uuid::Uuid; 0]);
}

/// Add one relay row of `parent` that waits for its start, recorded
/// `offset_secs` from now.
async fn relay_row(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    offset_secs: i64,
) -> uuid::Uuid {
    use autumn_harvest::schema::harvest_cross_shard_children as x;

    let child = ExecutionId::new_for_shard(ShardId::new(1)).as_uuid();
    let created_at = Timestamp::now() + SignedDuration::from_secs(offset_secs);
    diesel::insert_into(x::table)
        .values((
            x::child_exec_id.eq(child),
            x::parent_exec_id.eq(parent.as_uuid()),
            x::target_shard.eq(1),
            x::status.eq("PENDING_START"),
            x::workflow_name.eq("child_wf"),
            x::child_spec.eq(json!({})),
            x::created_at.eq(created_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("insert the relay row");
    child
}

/// A tree read passes its fetch window. The read gives the oldest rows of
/// the window, in a stable order, and no more. The leaf probe names each
/// parent once, however long its backlog. Twin of the SQLite
/// `the_pending_start_read_stops_at_its_window`.
#[tokio::test]
async fn the_pending_start_read_stops_at_its_window() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let parent = insert(&mut conn, root_spec(&format!("rp-{suffix}"))).await;
    let other = insert(&mut conn, root_spec(&format!("ro-{suffix}"))).await;
    let mut backlog = Vec::new();
    for offset in 0..6 {
        backlog.push(relay_row(&mut conn, parent, offset).await);
    }
    backlog.push(relay_row(&mut conn, other, 100).await);
    let parents = [parent.as_uuid(), other.as_uuid()];

    let window = load_pending_cross_shard_starts(&mut conn, &parents, Some(3))
        .await
        .expect("window");
    let read: Vec<uuid::Uuid> = window.iter().map(|start| start.child_exec_id).collect();
    assert_eq!(read, backlog[..3], "the oldest three rows, in record order");
    let empty = load_pending_cross_shard_starts(&mut conn, &parents, Some(0))
        .await
        .expect("empty window");
    assert_eq!(empty.len(), 0);
    let all = load_pending_cross_shard_starts(&mut conn, &parents, None)
        .await
        .expect("all");
    assert_eq!(all.len(), 7);

    let mut named = load_parents_with_pending_cross_shard_starts(&mut conn, &parents)
        .await
        .expect("probe");
    named.sort();
    let mut expected = parents.to_vec();
    expected.sort();
    assert_eq!(named, expected, "each parent once");
}

/// Add one relay row of `parent` that waits for its start, recorded at
/// `created_at`.
async fn relay_row_at(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    created_at: Timestamp,
) -> uuid::Uuid {
    use autumn_harvest::schema::harvest_cross_shard_children as x;

    let child = ExecutionId::new_for_shard(ShardId::new(1)).as_uuid();
    diesel::insert_into(x::table)
        .values((
            x::child_exec_id.eq(child),
            x::parent_exec_id.eq(parent.as_uuid()),
            x::target_shard.eq(1),
            x::status.eq("PENDING_START"),
            x::workflow_name.eq("child_wf"),
            x::child_spec.eq(json!({})),
            x::created_at.eq(created_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("insert the relay row");
    child
}

/// The child ids of one window of the children page relay read.
async fn page_ids(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    workflow_name: Option<&str>,
    before: Option<(Timestamp, uuid::Uuid)>,
    limit: i64,
) -> Vec<uuid::Uuid> {
    let page = PendingCrossShardStartPage {
        workflow_name: workflow_name.map(str::to_owned),
        before: before.map(|(started_at, exec_id)| WorkflowChildCursor {
            started_at,
            exec_id,
        }),
        limit,
    };
    load_pending_cross_shard_starts_page(conn, &[parent.as_uuid()], &page)
        .await
        .expect("page window")
        .into_iter()
        .map(|start| start.child_exec_id)
        .collect()
}

/// A children page reads one window of relay rows, newest record first,
/// then by child id, past its key, with its name filter. The existence
/// read names the held runs in one query, and the row read gives their
/// child rows. Twin of the SQLite
/// `the_pending_start_page_read_stops_at_its_window` and
/// `the_existence_read_names_the_runs_that_the_file_holds`.
#[tokio::test]
async fn the_pending_start_page_read_stops_at_its_window() {
    let (url, _guard) = setup_db().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let suffix = uuid::Uuid::new_v4();
    let parent = insert(&mut conn, root_spec(&format!("pp-{suffix}"))).await;
    let other = insert(&mut conn, root_spec(&format!("po-{suffix}"))).await;
    // Postgres keeps microseconds, so the keys here have no finer part.
    let base = Timestamp::from_microsecond(
        (Timestamp::now() - SignedDuration::from_mins(1)).as_microsecond(),
    )
    .unwrap();
    let at = |secs: i64| base + SignedDuration::from_secs(secs);
    let mut backlog = Vec::new();
    for secs in 0..4 {
        backlog.push(relay_row_at(&mut conn, parent, at(secs)).await);
    }
    let mut tied = [
        relay_row_at(&mut conn, parent, at(10)).await,
        relay_row_at(&mut conn, parent, at(10)).await,
    ];
    tied.sort();
    relay_row_at(&mut conn, other, at(100)).await;

    let first = page_ids(&mut conn, parent, None, None, 3).await;
    assert_eq!(first, [tied[1], tied[0], backlog[3]], "newest first, by id");
    let tie = page_ids(&mut conn, parent, None, Some((at(10), tied[1])), 3).await;
    assert_eq!(tie, [tied[0], backlog[3], backlog[2]], "past the tied key");
    let past = page_ids(&mut conn, parent, None, Some((at(3), backlog[3])), 2).await;
    assert_eq!(past, [backlog[2], backlog[1]]);
    let named = page_ids(&mut conn, parent, Some("child_wf"), None, 10).await;
    assert_eq!(named.len(), 6);
    let none = page_ids(&mut conn, parent, Some("other_wf"), None, 10).await;
    assert_eq!(none, [] as [uuid::Uuid; 0]);
    let empty = page_ids(&mut conn, parent, None, None, 0).await;
    assert_eq!(empty, [] as [uuid::Uuid; 0]);

    let mut held =
        load_existing_execution_ids(&mut conn, &[parent.as_uuid(), other.as_uuid(), backlog[0]])
            .await
            .expect("existence read");
    held.sort();
    let mut expected = [parent.as_uuid(), other.as_uuid()];
    expected.sort();
    assert_eq!(held, expected, "only the runs that the shard holds");
    let nothing = load_existing_execution_ids(&mut conn, &[])
        .await
        .expect("empty existence read");
    assert_eq!(nothing, [] as [uuid::Uuid; 0]);

    // The row read of a children page gives the child row of each held
    // run, whatever its parent, at depth 0.
    let child = insert(&mut conn, child_of(parent, &format!("pc-{suffix}"), -5)).await;
    let rows = load_workflow_children_by_id(
        &mut conn,
        &[
            child.as_uuid(),
            other.as_uuid(),
            backlog[0],
            child.as_uuid(),
        ],
    )
    .await
    .expect("row read");
    let mut ids: Vec<uuid::Uuid> = rows.iter().map(|row| row.exec_id.as_uuid()).collect();
    ids.sort();
    let mut expected = [child.as_uuid(), other.as_uuid()];
    expected.sort();
    assert_eq!(ids, expected, "only the runs that the shard holds, once");
    let row = rows
        .iter()
        .find(|row| row.exec_id == child)
        .expect("the child row");
    assert_eq!(row.workflow_name, "child_wf");
    assert_eq!(row.status, "RUNNING");
    assert_eq!(row.depth, 0);
    assert_eq!(row.await_mode, AwaitMode::Awaited);
    let none: Vec<ExecutionId> = load_workflow_children_by_id(&mut conn, &[])
        .await
        .expect("empty row read")
        .into_iter()
        .map(|row| row.exec_id)
        .collect();
    assert_eq!(none, [] as [ExecutionId; 0]);
}
