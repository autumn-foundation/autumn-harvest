//! Integration tests for `GET /api/harvest/workflows/{id}/tree` (issue #621).
//!
//! The recursive, cross-shard lineage tree. The pure walk (bounds, cycle
//! safety, nesting, summarisation) is unit-tested in
//! `crates/autumn-harvest-plugin/src/lineage.rs`. These tests verify the HTTP wiring.
//! They also prove what no unit test can: a child on a **different shard**
//! than its parent still appears in the tree.
//!
//! Execution: to run without Docker, set `HARVEST_TEST_DATABASE_URL` to a
//! Postgres **admin** URL. Each test creates its own database there. Otherwise
//! a testcontainers Postgres boots with the full migration bundle.

#![allow(clippy::too_many_lines, clippy::similar_names)]

use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;
use std::sync::Arc;

use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::schema::harvest_workflow_executions as wfx;
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

type HarvestApiApp = axum::Router;

/// Handle keeping a testcontainers Postgres alive for the test's duration
/// (`None` in the local-Postgres mode).
type DbGuard = Option<ContainerAsync<Postgres>>;

/// Admin URL of a Postgres that can create databases, plus a keep-alive guard.
async fn setup_server() -> (String, DbGuard) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

/// Create a fresh, fully-migrated database and return its URL.
///
/// Each shard gets its own database so the cross-shard tests exercise genuinely
/// independent stores rather than one database pretending to be two.
async fn create_shard_db(admin_url: &str, name: &str) -> String {
    let mut admin = AsyncPgConnection::establish(admin_url)
        .await
        .expect("connect to admin database");
    // Ignore "already exists" — a re-run against a local server is fine.
    let _ = diesel::sql_query(format!("CREATE DATABASE \"{name}\""))
        .execute(&mut admin)
        .await;

    let url = replace_database(admin_url, name);
    let mut conn = AsyncPgConnection::establish(&url)
        .await
        .expect("connect to fresh shard database");
    let bundle = String::from_utf8(init_sql()).expect("migration bundle is utf-8");
    conn.batch_execute(&bundle)
        .await
        .expect("apply migration bundle");
    url
}

fn replace_database(url: &str, name: &str) -> String {
    let (prefix, _) = url.rsplit_once('/').expect("url has a database segment");
    format!("{prefix}/{name}")
}

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn router_for(shards: &[i32]) -> ShardRouter {
    let ids: Vec<ShardId> = shards.iter().map(|s| ShardId::new(*s)).collect();
    ShardRouter::new(ids.clone(), ids, ShardId::new(shards[0]))
}

fn build_app(pool: HarvestDbPool, router: ShardRouter) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(pool);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("lineage-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        router,
    ));
    harvest_api_router(api_state)
}

/// Single-shard app plus a connection to its database.
async fn single_shard_app(admin_url: &str) -> (HarvestApiApp, AsyncPgConnection) {
    let url = create_shard_db(admin_url, &unique("lineage_s0")).await;
    let app = build_app(HarvestDbPool::from(build_pool(&url)), router_for(&[0]));
    let conn = AsyncPgConnection::establish(&url).await.expect("connect");
    (app, conn)
}

async fn get_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .header("x-harvest-admin", "true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, json)
}

struct Spec<'a> {
    shard: i32,
    workflow_name: &'a str,
    workflow_id: &'a str,
    state: &'a str,
    parent: Option<ExecutionId>,
    parent_close_policy: Option<&'a str>,
    offset_secs: i64,
}

impl<'a> Spec<'a> {
    const fn child(parent: ExecutionId, workflow_id: &'a str, offset: i64) -> Self {
        Self {
            shard: 0,
            workflow_name: "child_wf",
            workflow_id,
            state: "RUNNING",
            parent: Some(parent),
            parent_close_policy: None,
            offset_secs: offset,
        }
    }

    const fn root(workflow_id: &'a str) -> Self {
        Self {
            shard: 0,
            workflow_name: "root_wf",
            workflow_id,
            state: "RUNNING",
            parent: None,
            parent_close_policy: None,
            offset_secs: 0,
        }
    }

    const fn on_shard(mut self, shard: i32) -> Self {
        self.shard = shard;
        self
    }

    const fn in_state(mut self, state: &'a str) -> Self {
        self.state = state;
        self
    }

    const fn detached(mut self, policy: &'a str) -> Self {
        self.parent_close_policy = Some(policy);
        self
    }
}

async fn insert(conn: &mut AsyncPgConnection, spec: Spec<'_>) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(spec.shard));
    insert_as(conn, exec_id, spec).await
}

/// Insert the run of `spec` under the id `exec_id`.
async fn insert_as(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    spec: Spec<'_>,
) -> ExecutionId {
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: spec.workflow_name,
        workflow_id: spec.workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: spec.shard,
        input: json!({}).into(),
        parent_id: spec.parent.map(|p| p.as_uuid()),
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
    diesel::insert_into(wfx::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert execution");

    let started_at = Timestamp::now() + SignedDuration::from_secs(spec.offset_secs);
    let completed_at = if spec.state == "RUNNING" {
        None
    } else {
        Some(started_at + SignedDuration::from_secs(1))
    };
    diesel::update(wfx::table.find(exec_id.as_uuid()))
        .set((
            wfx::state.eq(spec.state),
            wfx::started_at.eq(started_at.to_diesel()),
            wfx::completed_at.eq(completed_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("set state");
    exec_id
}

fn children_of(node: &Value) -> &Vec<Value> {
    node["children"].as_array().expect("children array")
}

// ── 404 / 400 ────────────────────────────────────────────────────────────

#[tokio::test]
async fn unknown_root_returns_404() {
    let (admin, _guard) = setup_server().await;
    let (app, _conn) = single_shard_app(&admin).await;
    let unknown = ExecutionId::new_for_shard(ShardId::new(0));
    let (status, _) = get_json(&app, &format!("/workflows/{unknown}/tree")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "AC: 404 for an unknown root");
}

#[tokio::test]
async fn malformed_root_id_returns_400() {
    let (admin, _guard) = setup_server().await;
    let (app, _conn) = single_shard_app(&admin).await;
    let (status, _) = get_json(&app, "/workflows/not-a-uuid/tree").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn out_of_range_bounds_return_400_naming_the_offending_bound() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;
    let root = insert(&mut conn, Spec::root("r")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_depth=0")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("max_depth"),
        "the error must name the offending bound, got {body}"
    );

    let (status, _) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=999999")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = get_json(&app, &format!("/workflows/{root}/tree?max_depth=abc")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "non-numeric bound");
}

// ── Shape ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_leaf_root_returns_an_empty_children_array_not_an_error() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;
    let root = insert(&mut conn, Spec::root("leaf")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "AC: a leaf is not an error");
    assert_eq!(
        children_of(&body["root"]).as_slice(),
        [] as [serde_json::Value; 0]
    );
    assert_eq!(body["node_count"], 1);
    assert_eq!(body["truncated"], false);
}

#[tokio::test]
async fn a_four_level_tree_is_returned_nested_in_a_single_call() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    let l1 = insert(&mut conn, Spec::child(root, "l1", 1)).await;
    let l2 = insert(&mut conn, Spec::child(l1, "l2", 2)).await;
    let l3 = insert(&mut conn, Spec::child(l2, "l3", 3).in_state("FAILED")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["root"]["execution_id"], root.to_string());
    assert_eq!(body["node_count"], 4);
    assert_eq!(body["max_depth_reached"], 3);
    // The shared shape check that the SQLite suite runs too (issue #2468).
    wire_contract::tree_shape(&body);

    let n1 = &children_of(&body["root"])[0];
    assert_eq!(n1["execution_id"], l1.to_string());
    assert_eq!(n1["depth"], 1);
    let n2 = &children_of(n1)[0];
    assert_eq!(n2["execution_id"], l2.to_string());
    let n3 = &children_of(n2)[0];
    assert_eq!(n3["execution_id"], l3.to_string());
    assert_eq!(n3["depth"], 3);

    // AC: every node carries the full identity + lifecycle projection.
    assert_eq!(n3["state"], "FAILED");
    assert_eq!(n3["workflow_name"], "child_wf");
    assert_eq!(n3["workflow_id"], "l3");
    assert_eq!(n3["parent_id"], l2.to_string());
    assert!(!n3["started_at"].is_null());
    assert!(
        !n3["closed_at"].is_null(),
        "a terminal node reports closed_at"
    );
    assert_eq!(
        n1["closed_at"],
        Value::Null,
        "a live node has null closed_at"
    );
}

#[tokio::test]
async fn a_mid_tree_root_returns_only_the_subtree_below_it() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("top")).await;
    let mid = insert(&mut conn, Spec::child(root, "mid", 1)).await;
    let leaf = insert(&mut conn, Spec::child(mid, "leaf", 2)).await;
    // A sibling branch that must NOT appear when rooting at `mid`.
    let other = insert(&mut conn, Spec::child(root, "other", 3)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{mid}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["root"]["execution_id"], mid.to_string());
    assert_eq!(
        body["root"]["depth"], 0,
        "the chosen root is always depth 0"
    );
    assert_eq!(
        body["root"]["parent_id"],
        root.to_string(),
        "a mid-tree root still reports its own parent"
    );
    assert_eq!(body["node_count"], 2, "only mid + leaf");
    let kids = children_of(&body["root"]);
    assert_eq!(kids.len(), 1);
    assert_eq!(kids[0]["execution_id"], leaf.to_string());
    assert!(
        !body.to_string().contains(&other.to_string()),
        "the sibling branch must not leak into a subtree view"
    );
}

#[tokio::test]
async fn a_detached_child_reports_its_parent_close_policy() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("p")).await;
    insert(&mut conn, Spec::child(root, "awaited", 1)).await;
    insert(
        &mut conn,
        Spec::child(root, "detached", 2).detached("terminate"),
    )
    .await;
    // `await_mode` is "detached iff the stored policy parses". So the test
    // covers every accepted spelling. An unparsed one would report a detached
    // child as awaited.
    insert(
        &mut conn,
        Spec::child(root, "detached-abandon", 3).detached("abandon"),
    )
    .await;
    insert(
        &mut conn,
        Spec::child(root, "detached-cancel", 4).detached("request_cancel"),
    )
    .await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    let kids = children_of(&body["root"]);
    let awaited = kids
        .iter()
        .find(|c| c["workflow_id"] == "awaited")
        .expect("awaited child");
    assert_eq!(awaited["await_mode"], "awaited");
    assert_eq!(awaited["parent_close_policy"], Value::Null);

    let detached = kids
        .iter()
        .find(|c| c["workflow_id"] == "detached")
        .expect("detached child");
    assert_eq!(detached["await_mode"], "detached");
    assert_eq!(detached["parent_close_policy"], "terminate");

    for (wf_id, policy) in [
        ("detached-abandon", "abandon"),
        ("detached-cancel", "request_cancel"),
    ] {
        let node = kids
            .iter()
            .find(|c| c["workflow_id"] == wf_id)
            .unwrap_or_else(|| panic!("{wf_id} child"));
        assert_eq!(node["await_mode"], "detached", "{wf_id}");
        assert_eq!(node["parent_close_policy"], policy, "{wf_id}");
    }
}

/// The root's OWN projection is easy to leave unasserted, because every other
/// test roots at a live workflow. Rooting at a *finished* saga is the common
/// triage case, so its terminal timestamp and identity must survive.
#[tokio::test]
async fn a_terminal_root_reports_its_own_closed_at_and_identity() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("done").in_state("COMPLETED")).await;
    insert(&mut conn, Spec::child(root, "kid", 1)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    let node = &body["root"];
    assert_eq!(node["execution_id"], root.to_string());
    assert_eq!(node["workflow_name"], "root_wf");
    assert_eq!(node["workflow_id"], "done");
    assert_eq!(node["state"], "COMPLETED");
    assert_eq!(node["depth"], 0);
    assert!(
        !node["closed_at"].is_null(),
        "a terminal root must report when it closed, got {node}"
    );
    assert!(!node["started_at"].is_null());
}

/// A budget that fits the whole tree exactly is a COMPLETE answer. This is the
/// guard against over-correcting the truncation fixes into false positives.
#[tokio::test]
async fn a_budget_that_fits_the_tree_exactly_is_not_reported_as_truncated() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("exact")).await;
    insert(&mut conn, Spec::child(root, "a", 1)).await;
    insert(&mut conn, Spec::child(root, "b", 2)).await;

    // root + 2 children == 3, and there are no grandchildren.
    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=3")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node_count"], 3);
    assert_eq!(
        body["truncated"], false,
        "the whole tree fit; nothing was cut"
    );
    assert!(body["truncation_reason"].is_null());
    assert!(
        body["truncated_parent_ids"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
}

// ── Cross-shard (the headline AC) ────────────────────────────────────────

#[tokio::test]
async fn children_placed_on_a_different_shard_than_their_parent_appear_in_the_tree() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_x0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_x1")).await;

    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    // root -> (same-shard child, cross-shard child) -> cross-shard grandchild.
    let root = insert(&mut conn0, Spec::root("root")).await;
    let same = insert(&mut conn0, Spec::child(root, "same-shard", 1)).await;
    let cross = insert(&mut conn1, Spec::child(root, "cross-shard", 2).on_shard(1)).await;
    let grand = insert(
        &mut conn1,
        Spec::child(cross, "cross-grandchild", 3).on_shard(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "complete");
    assert_eq!(body["node_count"], 4, "root + 2 children + 1 grandchild");

    let rendered = body.to_string();
    assert!(rendered.contains(&same.to_string()), "same-shard child");
    assert!(
        rendered.contains(&cross.to_string()),
        "AC: a child on a DIFFERENT shard than its parent must appear"
    );
    assert!(
        rendered.contains(&grand.to_string()),
        "and the walk must continue through it"
    );

    // The cross-shard grandchild must be nested under the cross-shard child,
    // not flattened to the root.
    let cross_node = children_of(&body["root"])
        .iter()
        .find(|c| c["execution_id"] == cross.to_string())
        .expect("cross-shard child node")
        .clone();
    assert_eq!(cross_node["shard_id"], 1);
    assert_eq!(
        children_of(&cross_node)[0]["execution_id"],
        grand.to_string()
    );
}

#[tokio::test]
async fn an_unreachable_shard_degrades_to_partial_instead_of_failing_the_whole_call() {
    // Issue #756: a cross-shard read must not 500 during exactly the incident
    // it exists to triage.
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_p0")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = insert(&mut conn0, Spec::child(root, "reachable", 1)).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(
        ShardId::new(1),
        build_pool("postgres://postgres:postgres@127.0.0.1:1/nonexistent"),
    );
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "must not be a 500");
    assert_eq!(body["status"], "partial");
    let unavailable = body["unavailable_shards"]
        .as_array()
        .expect("unavailable_shards");
    assert_eq!(unavailable.len(), 1);
    assert_eq!(unavailable[0]["shard_id"], 1, "the down shard is named");
    // The reachable shard's rows still flow.
    assert!(body.to_string().contains(&child.to_string()));

    // Summary mode must carry the SAME verdict. A roll-up that reads
    // `complete` during an outage is worse than a partial tree, because the
    // counts look authoritative.
    let (status, summary) = get_json(&app, &format!("/workflows/{root}/tree?summary=true")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        summary["status"], "partial",
        "the summary must not claim a complete read"
    );
    let summary_unavailable = summary["unavailable_shards"]
        .as_array()
        .expect("summary names the down shard too");
    assert_eq!(summary_unavailable.len(), 1);
    assert_eq!(summary_unavailable[0]["shard_id"], 1);
}

/// The item of `exec` in a children answer.
fn item(body: &Value, exec: ExecutionId) -> &Value {
    body["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| item["exec_id"] == exec.to_string())
        .unwrap_or_else(|| panic!("{exec} is not an item: {body}"))
}

/// A child on a second shard and a grandchild on a third shard are in the
/// children read and in the tree read. Each row carries its own shard. Twin of the
/// SQLite `children_and_tree_gather_a_lineage_over_three_slot_files`.
#[tokio::test]
async fn children_and_tree_read_a_lineage_over_three_shards() {
    let (admin, _guard) = setup_server().await;
    let urls = [
        create_shard_db(&admin, &unique("lineage_t0")).await,
        create_shard_db(&admin, &unique("lineage_t1")).await,
        create_shard_db(&admin, &unique("lineage_t2")).await,
    ];
    let mut conn0 = AsyncPgConnection::establish(&urls[0])
        .await
        .expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&urls[1])
        .await
        .expect("shard 1");
    let mut conn2 = AsyncPgConnection::establish(&urls[2])
        .await
        .expect("shard 2");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = insert(&mut conn1, Spec::child(root, "child", 1).on_shard(1)).await;
    let grand = insert(&mut conn2, Spec::child(child, "grandchild", 2).on_shard(2)).await;

    let mut pools = BTreeMap::new();
    for (shard, url) in urls.iter().enumerate() {
        pools.insert(ShardId::new(i32::try_from(shard).unwrap()), build_pool(url));
    }
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1, 2]),
    );

    let (status, deep) = get_json(&app, &format!("/workflows/{root}/children?depth=1")).await;
    assert_eq!(status, StatusCode::OK, "{deep}");
    wire_contract::children_shape(&deep);
    assert_eq!(deep["items"].as_array().map(Vec::len), Some(2), "{deep}");
    assert_eq!(item(&deep, child)["shard_id"], 1, "{deep}");
    assert_eq!(item(&deep, child)["depth"], 0, "{deep}");
    assert_eq!(item(&deep, grand)["shard_id"], 2, "{deep}");
    assert_eq!(item(&deep, grand)["depth"], 1, "{deep}");

    let (status, direct) = get_json(&app, &format!("/workflows/{root}/children")).await;
    assert_eq!(status, StatusCode::OK, "{direct}");
    wire_contract::children_shape(&direct);
    assert_eq!(
        direct["items"].as_array().map(Vec::len),
        Some(1),
        "{direct}"
    );

    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 3, "{tree}");
    let middle = children_of(&tree["root"]);
    assert_eq!(middle.len(), 1, "{tree}");
    assert_eq!(middle[0]["execution_id"], child.to_string(), "{tree}");
    assert_eq!(middle[0]["shard_id"], 1, "{tree}");
    let leaves = children_of(&middle[0]);
    assert_eq!(leaves.len(), 1, "{tree}");
    assert_eq!(leaves[0]["execution_id"], grand.to_string(), "{tree}");
    assert_eq!(leaves[0]["shard_id"], 2, "{tree}");
}

/// A cross-shard child whose start the relay has not run yet is only a
/// relay row on the shard of its parent. The children read and the tree
/// read show it as a pending start on its target shard. Once the target
/// shard holds the child, each read shows that row once. Twin of the SQLite
/// `an_undelivered_cross_slot_start_shows_as_a_pending_start`.
#[tokio::test]
async fn a_pending_cross_shard_start_shows_in_children_and_tree() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_r0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_r1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = ExecutionId::new_for_shard(ShardId::new(1));
    diesel::insert_into(autumn_harvest::schema::harvest_cross_shard_children::table)
        .values(&autumn_harvest::models::NewCrossShardChildRow {
            child_exec_id: child.as_uuid(),
            parent_exec_id: root.as_uuid(),
            target_shard: 1,
            status: "PENDING_START".to_owned(),
            parent_close_policy: None,
            workflow_name: "child_wf".to_owned(),
            child_spec: json!({}),
        })
        .execute(&mut conn0)
        .await
        .expect("insert the relay row");

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, children) = get_json(&app, &format!("/workflows/{root}/children")).await;
    assert_eq!(status, StatusCode::OK, "{children}");
    wire_contract::children_shape(&children);
    assert_eq!(
        children["items"].as_array().map(Vec::len),
        Some(1),
        "{children}"
    );
    let pending = item(&children, child);
    assert_eq!(pending["status"], "PendingStart", "{children}");
    assert_eq!(pending["shard_id"], 1, "{children}");
    assert_eq!(pending["depth"], 0, "{children}");
    assert_eq!(pending["workflow_name"], "child_wf", "{children}");

    let (status, deep) = get_json(&app, &format!("/workflows/{root}/children?depth=1")).await;
    assert_eq!(status, StatusCode::OK, "{deep}");
    assert_eq!(item(&deep, child)["status"], "PendingStart", "{deep}");

    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    let below = children_of(&tree["root"]);
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(below[0]["execution_id"], child.to_string(), "{tree}");
    assert_eq!(below[0]["state"], "PENDING_START", "{tree}");
    assert_eq!(below[0]["shard_id"], 1, "{tree}");
    assert_eq!(below[0]["workflow_id"], child.to_string(), "{tree}");
    assert_eq!(below[0]["parent_id"], root.to_string(), "{tree}");

    // The relay created the child but has not marked its row yet. Each read
    // shows the row of the child, once.
    insert_as(&mut conn1, child, Spec::child(root, "child", 1).on_shard(1)).await;
    let (_, children) = get_json(&app, &format!("/workflows/{root}/children")).await;
    assert_eq!(
        children["items"].as_array().map(Vec::len),
        Some(1),
        "{children}"
    );
    assert_eq!(item(&children, child)["status"], "Running", "{children}");
    let (_, tree) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(tree["node_count"], 2, "{tree}");
    assert_eq!(children_of(&tree["root"])[0]["state"], "RUNNING", "{tree}");
}

/// The child ids of a children answer, sorted.
fn item_ids(body: &Value) -> Vec<String> {
    let mut ids: Vec<String> = body["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|item| item["exec_id"].as_str().map(str::to_owned))
        .collect();
    ids.sort();
    ids
}

/// The ids `ids` as strings, sorted.
fn sorted_ids(ids: &[ExecutionId]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    ids.sort();
    ids
}

/// The children filter `?status=PendingStart` selects the pending starts
/// only. Each other status leaves them out. A direct read and a deep read
/// filter in the same way. Twin of the SQLite
/// `a_status_filter_selects_the_pending_cross_slot_starts`.
#[tokio::test]
async fn a_status_filter_selects_the_pending_cross_shard_starts() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_f0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_f1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let done = insert(
        &mut conn0,
        Spec::child(root, "done", 1).in_state("COMPLETED"),
    )
    .await;
    let pending = ExecutionId::new_for_shard(ShardId::new(1));
    diesel::insert_into(autumn_harvest::schema::harvest_cross_shard_children::table)
        .values(&autumn_harvest::models::NewCrossShardChildRow {
            child_exec_id: pending.as_uuid(),
            parent_exec_id: root.as_uuid(),
            target_shard: 1,
            status: "PENDING_START".to_owned(),
            parent_close_policy: None,
            workflow_name: "child_wf".to_owned(),
            child_spec: json!({}),
        })
        .execute(&mut conn0)
        .await
        .expect("insert the relay row");

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );
    let base = format!("/workflows/{root}/children");

    let (status, all) = get_json(&app, &base).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    wire_contract::children_shape(&all);
    assert_eq!(item_ids(&all), sorted_ids(&[done, pending]), "{all}");
    assert_eq!(item(&all, done)["status"], "Completed", "{all}");
    assert_eq!(item(&all, pending)["status"], "PendingStart", "{all}");

    for query in ["status=PendingStart", "status=PendingStart&depth=1"] {
        let (status, only) = get_json(&app, &format!("{base}?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {only}");
        wire_contract::children_shape(&only);
        assert_eq!(item_ids(&only), sorted_ids(&[pending]), "{query}: {only}");
        assert_eq!(only["status"], "complete", "{query}: {only}");
    }
    for query in ["status=Completed", "status=Completed&depth=1"] {
        let (status, done_only) = get_json(&app, &format!("{base}?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {done_only}");
        assert_eq!(
            item_ids(&done_only),
            sorted_ids(&[done]),
            "{query}: {done_only}"
        );
    }
    for query in ["status=Running", "status=Running&depth=1"] {
        let (status, none) = get_json(&app, &format!("{base}?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {none}");
        assert_eq!(item_ids(&none), [] as [String; 0], "{query}: {none}");
    }
    let (status, both) = get_json(&app, &format!("{base}?status=Completed,PendingStart")).await;
    assert_eq!(status, StatusCode::OK, "{both}");
    assert_eq!(item_ids(&both), sorted_ids(&[done, pending]), "{both}");

    // The target shard holds the child, and its relay row still waits. The
    // relay creates a child before it marks the row. No read lists that
    // child as a pending start, with or without a filter.
    insert_as(
        &mut conn1,
        pending,
        Spec::child(root, "child", 2).on_shard(1),
    )
    .await;
    for query in ["status=PendingStart", "status=PendingStart&depth=1"] {
        let (status, after) = get_json(&app, &format!("{base}?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {after}");
        assert_eq!(item_ids(&after), [] as [String; 0], "{query}: {after}");
        assert_eq!(after["status"], "complete", "{query}: {after}");
    }
    for query in ["status=Running", "status=Running&depth=1"] {
        let (_, running) = get_json(&app, &format!("{base}?{query}")).await;
        assert_eq!(
            item_ids(&running),
            sorted_ids(&[pending]),
            "{query}: {running}"
        );
    }
    for query in ["", "?depth=1"] {
        let (_, all) = get_json(&app, &format!("{base}{query}")).await;
        assert_eq!(
            item_ids(&all),
            sorted_ids(&[done, pending]),
            "{query}: {all}"
        );
        assert_eq!(item(&all, pending)["status"], "Running", "{query}: {all}");
    }
    // A page that does not list the child still drops its relay row.
    assert_eq!(
        paged_ids(&app, &base).await,
        sorted_ids(&[done, pending]),
        "each child shows once over the pages"
    );
}

/// The child ids of every page of the children read `base`, one child a
/// page, sorted.
async fn paged_ids(app: &HarvestApiApp, base: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let page = cursor.as_ref().map_or_else(
            || format!("{base}?limit=1"),
            |cursor| format!("{base}?limit=1&cursor={cursor}"),
        );
        let (status, body) = get_json(app, &page).await;
        assert_eq!(status, StatusCode::OK, "{page}: {body}");
        ids.extend(item_ids(&body));
        match body["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.replace('|', "%7C")),
            None => break,
        }
    }
    ids.sort();
    ids
}

/// The leaf probe of a tree read counts a relay row that waits for its
/// start as a child. A tree cut at the child names that child as truncated,
/// though its own child is only a relay row. Twin of the SQLite
/// `the_leaf_probe_counts_a_pending_cross_slot_start`.
#[tokio::test]
async fn the_leaf_probe_counts_a_pending_cross_shard_start() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_p0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_p1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = insert(&mut conn0, Spec::child(root, "child", 1)).await;
    diesel::insert_into(autumn_harvest::schema::harvest_cross_shard_children::table)
        .values(&autumn_harvest::models::NewCrossShardChildRow {
            child_exec_id: ExecutionId::new_for_shard(ShardId::new(1)).as_uuid(),
            parent_exec_id: child.as_uuid(),
            target_shard: 1,
            status: "PENDING_START".to_owned(),
            parent_close_policy: None,
            workflow_name: "grandchild_wf".to_owned(),
            child_spec: json!({}),
        })
        .execute(&mut conn0)
        .await
        .expect("insert the relay row");

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree?max_depth=1")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 2, "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_depth", "{tree}");
    assert_eq!(
        tree["truncated_parent_ids"],
        json!([child.to_string()]),
        "{tree}"
    );
}

/// A parent with more pending cross-shard starts than `max_nodes` gives a
/// tree within the budget that reports the cut. The walk names the parent
/// of a row past the budget. `the_relay_rows_of_a_level_stop_at_the_fetch_window`
/// proves the bounded read. Twin of the SQLite
/// `a_pending_backlog_past_max_nodes_truncates_the_tree`.
#[tokio::test]
async fn a_pending_backlog_past_max_nodes_truncates_the_tree() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_b0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_b1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");

    let root = insert(&mut conn0, Spec::root("root")).await;
    for _ in 0..6 {
        diesel::insert_into(autumn_harvest::schema::harvest_cross_shard_children::table)
            .values(&autumn_harvest::models::NewCrossShardChildRow {
                child_exec_id: ExecutionId::new_for_shard(ShardId::new(1)).as_uuid(),
                parent_exec_id: root.as_uuid(),
                target_shard: 1,
                status: "PENDING_START".to_owned(),
                parent_close_policy: None,
                workflow_name: "child_wf".to_owned(),
                child_spec: json!({}),
            })
            .execute(&mut conn0)
            .await
            .expect("insert the relay row");
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=3")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 3, "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_nodes", "{tree}");
    assert_eq!(
        tree["truncated_parent_ids"],
        json!([root.to_string()]),
        "{tree}"
    );
    let below = children_of(&tree["root"]);
    assert_eq!(below.len(), 2, "{tree}");
    assert!(
        below.iter().all(|node| node["state"] == "PENDING_START"),
        "{tree}"
    );

    let (status, summary) = get_json(
        &app,
        &format!("/workflows/{root}/tree?max_nodes=3&summary=true"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["truncated"], true, "{summary}");
    assert_eq!(summary["total_descendants"], 2, "{summary}");
}

/// Add one relay row on `conn` of `parent` that waits for its start of
/// `child` on shard 1, recorded at `recorded_at`.
async fn insert_pending_start_at(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    child: uuid::Uuid,
    recorded_at: Timestamp,
) {
    use autumn_harvest::schema::harvest_cross_shard_children as relay;

    diesel::insert_into(relay::table)
        .values(&autumn_harvest::models::NewCrossShardChildRow {
            child_exec_id: child,
            parent_exec_id: parent.as_uuid(),
            target_shard: 1,
            status: "PENDING_START".to_owned(),
            parent_close_policy: None,
            workflow_name: "child_wf".to_owned(),
            child_spec: json!({}),
        })
        .execute(conn)
        .await
        .expect("insert the relay row");
    diesel::update(relay::table.filter(relay::child_exec_id.eq(child)))
        .set(relay::created_at.eq(recorded_at.to_diesel()))
        .execute(conn)
        .await
        .expect("set the record time");
}

/// A tree level reads at most one window of relay rows from each shard, and
/// a full window reports the cut. The window here holds a cycle row and the
/// real child. The cycle row takes a slot of the window but no node of the
/// budget. So the walk admits the child, sees no row past the budget, and
/// only the full window reports the cut. A read past the window would see
/// the third row and name the parent. Twin of the SQLite
/// `the_relay_rows_of_a_level_stop_at_the_fetch_window`.
#[tokio::test]
async fn the_relay_rows_of_a_level_stop_at_the_fetch_window() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_w0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_w1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = ExecutionId::new_for_shard(ShardId::new(1));
    let past = ExecutionId::new_for_shard(ShardId::new(1));
    let base = Timestamp::now() - SignedDuration::from_mins(1);
    // A cycle row before the child and one more row after it. The walk has
    // seen the root, so it skips the cycle row.
    for (row, at) in [
        (root, base - SignedDuration::from_secs(1)),
        (child, base),
        (past, base + SignedDuration::from_secs(1)),
    ] {
        insert_pending_start_at(&mut conn0, root, row.as_uuid(), at).await;
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    for query in ["max_nodes=2", "max_nodes=2&summary=true"] {
        let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {tree}");
        assert_eq!(tree["status"], "complete", "{query}: {tree}");
        assert_eq!(tree["truncated"], true, "{query}: {tree}");
        assert_eq!(tree["truncation_reason"], "max_nodes", "{query}: {tree}");
        assert_eq!(
            tree["truncated_parent_ids"],
            json!([]),
            "the row past the window is never read: {query}: {tree}"
        );
    }
    let (_, tree) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=2")).await;
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 2, "{tree}");
    let below = children_of(&tree["root"]);
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(below[0]["execution_id"], child.to_string(), "{tree}");
    assert_eq!(below[0]["state"], "PENDING_START", "{tree}");
}

/// A tree level drops a relay row whose child its target shard holds,
/// also when that child lies past the fetch window of the level.
/// The relay row of the newest child still waits here, and it holds an
/// older record time than each real child. A read that shows it lists the
/// child as `PENDING_START`, and the row takes the node of the oldest real
/// child. Twin of the SQLite
/// `a_tree_level_drops_a_relay_row_whose_child_is_past_its_window`.
#[tokio::test]
async fn a_tree_level_drops_a_relay_row_whose_child_is_past_its_window() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_x0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_x1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let oldest = insert(
        &mut conn1,
        Spec::child(root, "oldest", -30)
            .on_shard(1)
            .in_state("COMPLETED"),
    )
    .await;
    let older = insert(
        &mut conn1,
        Spec::child(root, "older", -20)
            .on_shard(1)
            .in_state("COMPLETED"),
    )
    .await;
    let newest = insert(&mut conn1, Spec::child(root, "newest", -10).on_shard(1)).await;
    // The relay created the newest child, and its relay row still waits.
    insert_pending_start_at(
        &mut conn0,
        root,
        newest.as_uuid(),
        Timestamp::now() - SignedDuration::from_hours(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    // A budget of one child gives a window of two rows. Shard 1 gives the
    // two oldest children, and the newest one lies past it.
    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=2")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    let below = children_of(&tree["root"]);
    assert!(
        below.iter().all(|node| node["state"] != "PENDING_START"),
        "a started child never shows as a pending start: {tree}"
    );
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(
        below[0]["execution_id"],
        oldest.to_string(),
        "the relay row takes no node of an older real child: {tree}"
    );
    assert_eq!(below[0]["state"], "COMPLETED", "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_nodes", "{tree}");
    assert_eq!(
        tree["truncated_parent_ids"],
        json!([root.to_string()]),
        "{tree}"
    );

    let (status, summary) = get_json(
        &app,
        &format!("/workflows/{root}/tree?max_nodes=2&summary=true"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["total_descendants"], 1, "{summary}");
    assert_eq!(summary["counts"]["completed"], 1, "{summary}");
    assert_eq!(summary["counts"]["pending_start"], Value::Null, "{summary}");

    let (status, whole) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "{whole}");
    let below = children_of(&whole["root"]);
    let mut listed: Vec<String> = below
        .iter()
        .filter_map(|node| node["execution_id"].as_str().map(str::to_owned))
        .collect();
    listed.sort();
    assert_eq!(listed, sorted_ids(&[oldest, older, newest]), "{whole}");
    assert!(
        below.iter().all(|node| node["state"] != "PENDING_START"),
        "{whole}"
    );
}

/// A tree level keeps a relay row whose target shard gave a window that
/// is not full, also when that shard holds its child.
///
/// The level reads the child runs of each shard before the relay rows. So
/// the relay can create a child between those reads. The child is then
/// absent from the level, and its relay row still waits. A window that is
/// not full cut no child, so the level shows the row as `PENDING_START`.
/// The test makes that state: shard 1 holds a run with no parent, and
/// shard 0 holds a relay row for it. Twin of the SQLite
/// `a_tree_level_keeps_a_relay_row_whose_target_window_is_not_full`.
#[tokio::test]
async fn a_tree_level_keeps_a_relay_row_whose_target_window_is_not_full() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_w0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_w1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let listed = insert(
        &mut conn1,
        Spec::child(root, "listed", -20)
            .on_shard(1)
            .in_state("COMPLETED"),
    )
    .await;
    // The relay created this child after the level read of shard 1. The
    // run has no parent, so the level read leaves it out as the race does.
    let late = insert(&mut conn1, Spec::root("late").on_shard(1)).await;
    insert_pending_start_at(
        &mut conn0,
        root,
        late.as_uuid(),
        Timestamp::now() - SignedDuration::from_hours(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, tree) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    wire_contract::tree_shape(&tree);
    let below = children_of(&tree["root"]);
    let state_of = |exec: ExecutionId| {
        below
            .iter()
            .find(|node| node["execution_id"] == exec.to_string())
            .map(|node| node["state"].clone())
    };
    assert_eq!(below.len(), 2, "{tree}");
    assert_eq!(state_of(listed), Some(json!("COMPLETED")), "{tree}");
    assert_eq!(
        state_of(late),
        Some(json!("PENDING_START")),
        "a child that no window cut keeps its relay row: {tree}"
    );
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], false, "{tree}");
}

/// The execution id in the children cursor of `body`.
fn cursor_id(body: &Value) -> Option<String> {
    body["next_cursor"]
        .as_str()
        .and_then(|cursor| cursor.split_once('|'))
        .map(|(_, id)| id.to_owned())
}

/// A children page shows a child that the relay created after the child
/// read of its target shard, while the relay row still waits.
///
/// The page reads the child runs of each shard before the relay rows. So
/// the relay can create a child between those reads. The child is then
/// absent from the child read, and its relay row still waits. The page
/// reads the run of that child from its target shard, and the run shows
/// with its own status. The filters and the cursor of the page apply to
/// that run, so it shows once and in its place. The test makes that state:
/// shard 1 holds a run with no parent, and shard 0 holds a relay row for
/// it. No window is full. Twin of the SQLite
/// `a_children_page_shows_a_child_that_its_child_read_did_not_list`.
#[tokio::test]
async fn a_children_page_shows_a_child_that_its_child_read_did_not_list() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_r0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_r1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let listed = insert(
        &mut conn1,
        Spec::child(root, "listed", -20)
            .on_shard(1)
            .in_state("COMPLETED"),
    )
    .await;
    // The relay created this child after the child read of shard 1. The
    // run has no parent, so the child read leaves it out as the race does.
    let late = insert(
        &mut conn1,
        Spec {
            parent: None,
            ..Spec::child(root, "late", 0).on_shard(1)
        },
    )
    .await;
    insert_pending_start_at(
        &mut conn0,
        root,
        late.as_uuid(),
        Timestamp::now() - SignedDuration::from_hours(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );
    let base = format!("/workflows/{root}/children");

    let (status, all) = get_json(&app, &format!("{base}?limit=10")).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    wire_contract::children_shape(&all);
    assert_eq!(all["status"], "complete", "{all}");
    assert_eq!(
        item_ids(&all),
        sorted_ids(&[listed, late]),
        "the late child shows: {all}"
    );
    assert_eq!(item(&all, late)["status"], "Running", "{all}");

    // The late child starts last, so it leads the first page. The second
    // page is past it, so the late child does not show again.
    let (_, first) = get_json(&app, &format!("{base}?limit=1")).await;
    assert_eq!(first["status"], "complete", "{first}");
    assert_eq!(item_ids(&first), sorted_ids(&[late]), "{first}");
    assert_eq!(cursor_id(&first), Some(late.to_string()), "{first}");
    let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
    let (_, second) = get_json(&app, &format!("{base}?limit=1&cursor={cursor}")).await;
    assert_eq!(second["status"], "complete", "{second}");
    assert_eq!(item_ids(&second), sorted_ids(&[listed]), "{second}");
    assert_eq!(second["next_cursor"], Value::Null, "{second}");

    for (filter, expected) in [
        ("status=PendingStart", Vec::new()),
        ("status=Running,PendingStart", sorted_ids(&[late])),
        ("status=Completed", sorted_ids(&[listed])),
        ("workflow_name=child_wf", sorted_ids(&[listed, late])),
        ("workflow_name=other_wf", Vec::new()),
    ] {
        let (status, page) = get_json(&app, &format!("{base}?{filter}")).await;
        assert_eq!(status, StatusCode::OK, "{filter}: {page}");
        assert_eq!(page["status"], "complete", "{filter}: {page}");
        assert_eq!(item_ids(&page), expected, "{filter}: {page}");
    }

    // A deep read reads each child run of the level. It probes the held
    // run of the relay row, as a page does, so the late child shows there
    // too.
    let (_, deep) = get_json(&app, &format!("{base}?limit=10&depth=1")).await;
    assert_eq!(deep["status"], "complete", "{deep}");
    assert_eq!(item_ids(&deep), sorted_ids(&[listed, late]), "{deep}");
}

/// A children page reads one window of relay rows past its cursor, newest
/// first, with its status and name filters in the query. The newest row
/// belongs to a child that its target shard holds already, so the read
/// drops it. The page then reads one more window to fill itself. The
/// oldest relay row is past each window, and a read that reaches it fails.
/// See [`refuse_relay_reads_of`]. So a page that reads only its window stays
/// complete. Twin of the SQLite
/// `a_children_page_reads_one_window_of_relay_rows`.
#[tokio::test]
async fn a_children_page_reads_one_window_of_relay_rows() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_p0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_p1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let held = ExecutionId::new_for_shard(ShardId::new(1));
    let newest = ExecutionId::new_for_shard(ShardId::new(1));
    let newer = ExecutionId::new_for_shard(ShardId::new(1));
    let child = ExecutionId::new_for_shard(ShardId::new(1));
    let old = ExecutionId::new_for_shard(ShardId::new(1));
    let base = Timestamp::now() - SignedDuration::from_mins(1);
    for (row, at) in [
        (held, base + SignedDuration::from_secs(3)),
        (newest, base + SignedDuration::from_secs(2)),
        (newer, base + SignedDuration::from_secs(1)),
        (child, base),
        (old, base - SignedDuration::from_secs(1_000)),
    ] {
        insert_pending_start_at(&mut conn0, root, row.as_uuid(), at).await;
    }
    // The relay created this child on its target shard, and its relay row
    // still waits.
    insert_as(
        &mut conn1,
        held,
        Spec::child(root, "held", -3_600).on_shard(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );
    let base_uri = format!("/workflows/{root}/children");

    for depth in ["", "&depth=1"] {
        let (status, all) = get_json(&app, &format!("{base_uri}?limit=10{depth}")).await;
        assert_eq!(status, StatusCode::OK, "{depth}: {all}");
        assert_eq!(all["status"], "complete", "{depth}: {all}");
        assert_eq!(
            item_ids(&all),
            sorted_ids(&[held, newest, newer, child, old]),
            "each child shows once: {depth}: {all}"
        );
        assert_eq!(item(&all, held)["status"], "Running", "{depth}: {all}");
    }

    refuse_relay_reads_of(&mut conn0, old).await;
    // The control: a read that reaches the oldest relay row fails shard 0.
    for depth in ["", "&depth=1"] {
        let (status, control) = get_json(&app, &format!("{base_uri}?limit=10{depth}")).await;
        assert_eq!(status, StatusCode::OK, "{depth}: {control}");
        assert_eq!(control["status"], "partial", "{depth}: {control}");
    }

    for depth in ["", "&depth=1"] {
        let query = format!("status=PendingStart&limit=1{depth}");
        let (status, first) = get_json(&app, &format!("{base_uri}?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {first}");
        wire_contract::children_shape(&first);
        assert_eq!(first["status"], "complete", "{query}: {first}");
        assert_eq!(item_ids(&first), sorted_ids(&[newest]), "{query}: {first}");
        assert_eq!(
            cursor_id(&first),
            Some(newest.to_string()),
            "the dropped row leaves the page a next cursor: {query}: {first}"
        );
        let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
        let (status, second) = get_json(&app, &format!("{base_uri}?{query}&cursor={cursor}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {second}");
        assert_eq!(second["status"], "complete", "{query}: {second}");
        assert_eq!(item_ids(&second), sorted_ids(&[newer]), "{query}: {second}");
        assert_eq!(
            cursor_id(&second),
            Some(newer.to_string()),
            "{query}: {second}"
        );

        // A status filter without PendingStart reads no relay row, so only
        // the started child shows. A name filter in the query reads none.
        for (filter, expected) in [
            ("status=Running", sorted_ids(&[held])),
            ("workflow_name=other_wf", Vec::new()),
        ] {
            let (status, page) = get_json(&app, &format!("{base_uri}?{filter}{depth}")).await;
            assert_eq!(status, StatusCode::OK, "{filter}{depth}: {page}");
            assert_eq!(page["status"], "complete", "{filter}{depth}: {page}");
            assert_eq!(item_ids(&page), expected, "{filter}{depth}: {page}");
        }
    }
}

/// The child ids of every page of the children read `base`, one child a
/// page, in page order. Each page must be complete.
async fn ordered_page_ids(app: &HarvestApiApp, base: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..20 {
        let page = cursor.as_ref().map_or_else(
            || format!("{base}?limit=1"),
            |cursor| format!("{base}?limit=1&cursor={cursor}"),
        );
        let (status, body) = get_json(app, &page).await;
        assert_eq!(status, StatusCode::OK, "{page}: {body}");
        assert_eq!(body["status"], "complete", "{page}: {body}");
        ids.extend(item_ids(&body));
        match body["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.replace('|', "%7C")),
            None => break,
        }
    }
    ids
}

/// A children page counts each held run toward its window.
///
/// Each relay row here belongs to a child that its target shard holds. The
/// runs have no parent, so no child read lists them. Each run shows in
/// place of its relay row. A page of one child reads one window of relay
/// rows, as a page of waiting rows does. The oldest relay row is past that
/// window, and a read that reaches it fails. See [`refuse_relay_reads_of`].
/// So a page that reads each window of the backlog while its held runs pile
/// up turns partial. Twin of the SQLite
/// `a_children_page_counts_its_held_runs_toward_its_window`.
#[tokio::test]
async fn a_children_page_counts_its_held_runs_toward_its_window() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_h0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_h1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");

    let root = insert(&mut conn0, Spec::root("root")).await;
    let base = Timestamp::now() - SignedDuration::from_hours(1);
    let names: Vec<String> = (0..8).map(|n| format!("held{n}")).collect();
    let mut held = Vec::new();
    for (n, name) in (0_i64..).zip(&names) {
        let child = ExecutionId::new_for_shard(ShardId::new(1));
        insert_pending_start_at(
            &mut conn0,
            root,
            child.as_uuid(),
            base + SignedDuration::from_secs(n),
        )
        .await;
        // The relay created this child, and its relay row still waits.
        insert_as(
            &mut conn1,
            child,
            Spec {
                parent: None,
                ..Spec::child(root, name, n - 100).on_shard(1)
            },
        )
        .await;
        held.push(child);
    }
    let old = ExecutionId::new_for_shard(ShardId::new(1));
    insert_pending_start_at(
        &mut conn0,
        root,
        old.as_uuid(),
        base - SignedDuration::from_hours(1),
    )
    .await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );
    let base_uri = format!("/workflows/{root}/children");

    // The cursor reaches each child once, newest start first.
    let mut expected: Vec<String> = held.iter().rev().map(ToString::to_string).collect();
    expected.push(old.to_string());
    assert_eq!(ordered_page_ids(&app, &base_uri).await, expected);

    refuse_relay_reads_of(&mut conn0, old).await;
    // The control: a read that reaches the oldest relay row fails shard 0.
    let (status, control) = get_json(&app, &format!("{base_uri}?limit=10")).await;
    assert_eq!(status, StatusCode::OK, "{control}");
    assert_eq!(control["status"], "partial", "{control}");

    let newest = held[held.len() - 1];
    let (status, first) = get_json(&app, &format!("{base_uri}?limit=1")).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    wire_contract::children_shape(&first);
    assert_eq!(
        first["status"], "complete",
        "the held runs fill the window: {first}"
    );
    assert_eq!(item_ids(&first), sorted_ids(&[newest]), "{first}");
    assert_ne!(item(&first, newest)["status"], "PendingStart", "{first}");
    assert_eq!(cursor_id(&first), Some(newest.to_string()), "{first}");
    let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
    let (status, second) = get_json(&app, &format!("{base_uri}?limit=1&cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["status"], "complete", "{second}");
    let next = held[held.len() - 2];
    assert_eq!(item_ids(&second), sorted_ids(&[next]), "{second}");
    assert_eq!(cursor_id(&second), Some(next.to_string()), "{second}");
}

/// Makes each read of the relay row of `child` on `conn` fail.
///
/// A view takes the name of the relay table. Its `target_shard` column
/// calls a function that raises for `child`. The function is `STABLE`, so
/// the planner merges the view into the read. A volatile function stops
/// that merge. The planner evaluates the costly function above the sort,
/// for each row that the `LIMIT` passes.
/// So a read fails only when the row is in its output. This is the Postgres
/// form of the corrupt row of the SQLite twin.
async fn refuse_relay_reads_of(conn: &mut AsyncPgConnection, child: ExecutionId) {
    conn.batch_execute(&format!(
        "ALTER TABLE harvest_cross_shard_children RENAME TO harvest_cross_shard_children_rows;
         CREATE FUNCTION harvest_test_refuse_relay_row(child UUID, shard INTEGER)
             RETURNS INTEGER LANGUAGE plpgsql STABLE AS $$
         BEGIN
             IF child = '{child}' THEN
                 RAISE EXCEPTION 'the read reached the relay row past its window';
             END IF;
             RETURN shard;
         END $$;
         CREATE VIEW harvest_cross_shard_children AS
             SELECT child_exec_id, parent_exec_id,
                    harvest_test_refuse_relay_row(child_exec_id, target_shard) AS target_shard,
                    status, cancel_requested, parent_close_policy, workflow_name,
                    child_spec, created_at, attempts, last_error, last_attempt_at,
                    cancel_reason
             FROM harvest_cross_shard_children_rows;",
        child = child.as_uuid(),
    ))
    .await
    .expect("refuse the reads of one relay row");
}

/// A shard that the children read cannot reach makes it partial. The answer
/// names the shard and keeps the rows of each other shard. Twin of the
/// SQLite `an_unreadable_slot_file_gives_a_partial_lineage`.
#[tokio::test]
async fn an_unreachable_shard_degrades_children_and_tree_to_partial() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_q0")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = insert(&mut conn0, Spec::child(root, "reachable", 1)).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(
        ShardId::new(1),
        build_pool("postgres://postgres:postgres@127.0.0.1:1/nonexistent"),
    );
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    for path in [
        format!("/workflows/{root}/children"),
        format!("/workflows/{root}/children?depth=1"),
        format!("/workflows/{root}/tree"),
    ] {
        let (status, body) = get_json(&app, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body["status"], "partial", "{path}: {body}");
        let unavailable = body["unavailable_shards"]
            .as_array()
            .expect("unavailable_shards");
        assert_eq!(unavailable.len(), 1, "{path}: {body}");
        assert_eq!(unavailable[0]["shard_id"], 1, "{path}: {body}");
        assert!(
            body.to_string().contains(&child.to_string()),
            "{path}: {body}"
        );
    }
}

// ── Bounds (AC: no silent cap) ───────────────────────────────────────────

#[tokio::test]
async fn max_depth_truncation_flags_the_reason_and_names_the_dropped_parent() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("deep")).await;
    let l1 = insert(&mut conn, Spec::child(root, "l1", 1)).await;
    let l2 = insert(&mut conn, Spec::child(l1, "l2", 2)).await;
    insert(&mut conn, Spec::child(l2, "l3", 3)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_depth=2")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["truncated"], true);
    assert_eq!(body["truncation_reason"], "max_depth");
    assert_eq!(body["max_depth_reached"], 2);
    let dropped = body["truncated_parent_ids"]
        .as_array()
        .expect("truncated_parent_ids");
    assert_eq!(
        dropped,
        &vec![Value::String(l2.to_string())],
        "AC: the dropped subtree is named by its parent execution_id"
    );
    assert_eq!(
        body["limits"]["max_depth"], 2,
        "the applied bound is echoed"
    );
}

#[tokio::test]
async fn a_tree_that_ends_exactly_at_the_depth_cap_is_not_reported_truncated() {
    // No false-positive truncation: the probe must prove children exist.
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("exact")).await;
    insert(&mut conn, Spec::child(root, "l1", 1)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_depth=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["truncated"], false);
    assert_eq!(body["truncation_reason"], Value::Null);
    assert_eq!(
        body["truncated_parent_ids"]
            .as_array()
            .expect("array")
            .as_slice(),
        [] as [serde_json::Value; 0]
    );
}

#[tokio::test]
async fn max_nodes_truncation_flags_the_reason_and_names_the_dropped_parent() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("wide")).await;
    for i in 0..5 {
        insert(&mut conn, Spec::child(root, &format!("c{i}"), i)).await;
    }

    // root + 2 children.
    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=3")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["truncated"], true);
    assert_eq!(body["truncation_reason"], "max_nodes");
    assert_eq!(body["node_count"], 3);
    assert_eq!(children_of(&body["root"]).len(), 2);
    let dropped = body["truncated_parent_ids"].as_array().expect("array");
    assert!(
        dropped.contains(&Value::String(root.to_string())),
        "the parent whose children were dropped is named"
    );
}

/// `max_nodes=1` spends the entire budget on the root, so the walk breaks
/// before it queries a shard. That must still count as a truncation.
/// Otherwise a root with children looks like a leaf, the silent cap AC4
/// forbids.
#[tokio::test]
async fn a_budget_that_only_fits_the_root_is_still_reported_as_truncated() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("budget-one")).await;
    insert(&mut conn, Spec::child(root, "only-child", 0)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node_count"], 1);
    assert_eq!(
        body["truncated"], true,
        "the root provably has a child that did not fit the budget"
    );
    assert_eq!(body["truncation_reason"], "max_nodes");
    let dropped = body["truncated_parent_ids"].as_array().expect("array");
    assert!(
        dropped.contains(&Value::String(root.to_string())),
        "the root is named so the operator can re-root with a bigger budget"
    );
}

/// The mirror of the test above: when the root genuinely has no children, a
/// budget of one is a *complete* answer, not a truncated one.
#[tokio::test]
async fn a_childless_root_at_the_budget_floor_is_not_reported_as_truncated() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("budget-one-leaf")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node_count"], 1);
    assert_eq!(body["truncated"], false, "a leaf is a complete answer");
    assert!(body["truncation_reason"].is_null());
}

/// A budget that is spent EXACTLY (no row is ever rejected for budget) still
/// stopped the walk for `max_nodes`, not `max_depth`. An alerting consumer
/// keys on the wire string, so raising the wrong bound must not be suggested.
#[tokio::test]
async fn an_exactly_spent_budget_reports_max_nodes_not_max_depth() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    // root -> a -> c : a chain, so each level admits exactly one node.
    let root = insert(&mut conn, Spec::root("chain-root")).await;
    let a = insert(&mut conn, Spec::child(root, "a", 0)).await;
    insert(&mut conn, Spec::child(a, "c", 1)).await;

    // root + a fits exactly; `c` is never fetched and nothing is rejected.
    let (status, body) = get_json(
        &app,
        &format!("/workflows/{root}/tree?max_nodes=2&max_depth=20"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node_count"], 2);
    assert_eq!(body["truncated"], true);
    assert_eq!(
        body["truncation_reason"], "max_nodes",
        "the node budget is what stopped the walk; max_depth was nowhere near"
    );
}

/// An unrecognised `summary` value must be rejected, not treated as `false`.
/// A caller who asks for a roll-up and gets a full tree with a 200 cannot
/// notice the typo.
#[tokio::test]
async fn an_unrecognised_summary_value_is_rejected() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;
    let root = insert(&mut conn, Spec::root("summary-typo")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?summary=yes")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("summary"),
        "the error names the offending parameter, got {body}"
    );

    // The accepted spellings still work, in both cases.
    for (value, expect_summary) in [
        ("true", true),
        ("TRUE", true),
        ("1", true),
        ("false", false),
    ] {
        let (status, body) =
            get_json(&app, &format!("/workflows/{root}/tree?summary={value}")).await;
        assert_eq!(status, StatusCode::OK, "summary={value}");
        assert_eq!(
            body.get("counts").is_some(),
            expect_summary,
            "summary={value} should{} produce a roll-up",
            if expect_summary { "" } else { " not" }
        );
    }
}

/// `status` must be evidence-based. A shard that was never queried cannot be
/// reported as inspected — otherwise a total outage reads `complete`.
#[tokio::test]
async fn a_shard_that_was_never_queried_is_not_reported_as_inspected() {
    let (admin, _guard) = setup_server().await;
    let shard0 = create_shard_db(&admin, &unique("lineage_s0")).await;
    let pool0 = build_pool(&shard0);

    // Shard 1 is known to the router but its pool points nowhere reachable.
    let dead = replace_database(&admin, "definitely_not_a_database");
    let pools = std::collections::BTreeMap::from([
        (ShardId::new(0), pool0.clone()),
        (ShardId::new(1), build_pool(&dead)),
    ]);
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );
    let mut conn = pool0.get().await.expect("shard 0 conn");

    let root = insert(&mut conn, Spec::root("never-queried")).await;
    insert(&mut conn, Spec::child(root, "kid", 0)).await;

    // Budget of one: the walk breaks before touching either shard.
    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(
        body["status"], "complete",
        "no shard was queried, so the read cannot claim to be complete"
    );
}

// ── Retention-summarised lineage (issue #752) ─────────────────────────────

/// Insert a `harvest_execution_summaries` row for a child that was demoted by
/// tiered summary retention and had its execution row collected.
async fn demote_child_to_summary(
    conn: &mut AsyncPgConnection,
    child: ExecutionId,
    parent: ExecutionId,
    state: &str,
) {
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
         (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
          shard_id, parent_id, summarized_at) \
         VALUES ($1, 'demoted_child', 'demoted-1', $2, NOW(), NOW(), 0, $3, NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(child.as_uuid())
    .bind::<diesel::sql_types::Text, _>(state.to_string())
    .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
    .execute(conn)
    .await
    .expect("insert summary row");
}

/// A terminal child demoted into a retention summary is invisible to a walk of
/// `harvest_workflow_executions`. The tree must not then claim completeness.
/// Otherwise a FAILED child yields `truncated: false` and `counts.failed == 0`.
/// The bounds machinery exists to prevent that silent omission.
#[tokio::test]
async fn a_child_demoted_into_a_retention_summary_is_reported_not_silently_dropped() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    let live = insert(&mut conn, Spec::child(root, "live_child", 0)).await;

    // A FAILED child that retention already demoted: summary row only, no
    // execution row.
    let demoted = ExecutionId::new_for_shard(ShardId::new(0));
    demote_child_to_summary(&mut conn, demoted, root, "FAILED").await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);

    // The live child is still returned normally.
    let kids = body["root"]["children"].as_array().expect("children array");
    assert_eq!(kids.len(), 1, "only the live child can be nested: {body}");
    assert_eq!(kids[0]["execution_id"], live.to_string());

    // ...but the omission must be surfaced, naming the live parent to act from.
    let named = body["retained_summary_parent_ids"]
        .as_array()
        .expect("retained_summary_parent_ids must be present");
    assert!(
        named.iter().any(|v| v == &json!(root.to_string())),
        "the root has a retention-summarised child and must be named: {body}"
    );
}

/// `retained_summary_parent_ids` must only ever name nodes the caller can
/// actually find in the tree it was handed — the contract's literal wording.
///
/// The trap: the walk's `visited` set is the cycle/duplicate guard, and it
/// deliberately retains an id that was rejected for budget. Probing that
/// superset would name a node that `max_nodes` dropped, handing the operator
/// an id they cannot locate in the response.
#[tokio::test]
async fn a_budget_dropped_node_is_never_named_as_a_retention_summary_parent() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    // Two children, oldest first so admission order is deterministic.
    let kept = insert(&mut conn, Spec::child(root, "kept", 0)).await;
    let dropped = insert(&mut conn, Spec::child(root, "dropped", 1)).await;

    // The node that will NOT survive the budget is the one with a demoted
    // child, so a `visited`-sourced probe would name it.
    let demoted = ExecutionId::new_for_shard(ShardId::new(0));
    demote_child_to_summary(&mut conn, demoted, dropped, "FAILED").await;

    // Budget for root + exactly one child.
    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?max_nodes=2")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["truncated"], json!(true), "the budget was hit: {body}");

    let kids = body["root"]["children"].as_array().expect("children array");
    assert_eq!(kids.len(), 1, "only one child fits the budget: {body}");
    assert_eq!(kids[0]["execution_id"], kept.to_string());

    let named = body["retained_summary_parent_ids"]
        .as_array()
        .expect("retained_summary_parent_ids must be present");
    assert!(
        !named.iter().any(|v| v == &json!(dropped.to_string())),
        "the budget-dropped node is absent from the tree, so naming it would \
         hand the operator an id they cannot find: {body}"
    );
}

/// The signal must not fire on the default configuration — with summary
/// retention off there are no summary rows, so an ordinary tree stays clean.
#[tokio::test]
async fn a_tree_with_no_summarised_children_reports_none_omitted() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    insert(&mut conn, Spec::child(root, "kid", 0)).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["retained_summary_parent_ids"],
        json!([]),
        "no summaries exist, so nothing may be reported as omitted: {body}"
    );
    assert_eq!(body["truncated"], json!(false));
    assert_eq!(body["status"], json!("complete"));
}

/// A summarised child hanging off a *non-root* node must also be caught — the
/// probe covers every admitted id, not just the unexpanded frontier.
#[tokio::test]
async fn a_summarised_child_of_an_interior_node_is_reported() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    let mid = insert(&mut conn, Spec::child(root, "mid", 0)).await;

    let demoted = ExecutionId::new_for_shard(ShardId::new(0));
    demote_child_to_summary(&mut conn, demoted, mid, "FAILED").await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(status, StatusCode::OK);
    let named = body["retained_summary_parent_ids"]
        .as_array()
        .expect("retained_summary_parent_ids must be present");
    assert!(
        named.iter().any(|v| v == &json!(mid.to_string())),
        "the interior node, not just the root, must be named: {body}"
    );
}

/// The roll-up carries the same signal, so a `--summary` triage pass cannot
/// read `failed: 0` as authoritative when lineage was omitted.
#[tokio::test]
async fn summary_mode_also_reports_retained_summary_parents() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("saga")).await;
    let demoted = ExecutionId::new_for_shard(ShardId::new(0));
    demote_child_to_summary(&mut conn, demoted, root, "FAILED").await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?summary=true")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["counts"]["failed"],
        json!(0),
        "the demoted child is not counted"
    );
    let named = body["retained_summary_parent_ids"]
        .as_array()
        .expect("summary shape must carry the signal too");
    assert!(
        named.iter().any(|v| v == &json!(root.to_string())),
        "a zero failed-count must not read as authoritative: {body}"
    );
}

// ── Root resolution vs. the default-shard fallback ────────────────────────

/// The root lookup must not silently fall back to the default shard.
///
/// `ShardedDbPool::pool_for` falls back to the default shard when the requested
/// shard has no entry. So the lenient `pool_for_execution` would query the
/// **wrong database** for the root and answer a confident `404`. The execution
/// may well exist on its own shard. The business-id resolver (#805) fails
/// closed against that false negative. It would also contradict this
/// endpoint's own fan-out, which reports a router-known shard with no pool as
/// `unavailable`, not empty.
#[tokio::test]
async fn a_root_on_a_router_known_shard_with_no_pool_is_503_not_a_false_404() {
    let (admin, _guard) = setup_server().await;
    let shard0 = create_shard_db(&admin, &unique("lineage_s0")).await;

    // The router knows shards 0 and 1, but this process only has a pool for 0.
    // That is the documented mid-rollout state of a shard add: readable_shards
    // widens before the pool is configured.
    let pools = BTreeMap::from([(ShardId::new(0), build_pool(&shard0))]);
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    // An id whose embedded shard is 1 — the shard we cannot query.
    let root = ExecutionId::new_for_shard(ShardId::new(1));

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the owning shard could not be queried, so existence is unknown — \
         answering 404 would be a false negative; body: {body}"
    );
    let message = body.to_string();
    assert!(
        message.contains('1'),
        "the response must name the shard that could not be queried: {message}"
    );
}

/// ...but the fix must not give a confusing `503` for an id that no shard in
/// this deployment could host. A wrong pasted UUID decodes to an arbitrary
/// shard number. A shard unknown to the router stays a clean `404`.
#[tokio::test]
async fn a_root_on_a_shard_this_deployment_does_not_know_is_still_404() {
    let (admin, _guard) = setup_server().await;
    let (app, _conn) = single_shard_app(&admin).await;

    // Shard 7 is neither a configured pool nor known to the router.
    let root = ExecutionId::new_for_shard(ShardId::new(7));

    let (status, _body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no shard in this deployment could host that id, so 404 is honest"
    );
}

// ── Cycle safety ─────────────────────────────────────────────────────────

#[tokio::test]
async fn a_parent_id_cycle_terminates_instead_of_recursing_forever() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    // A -> B, then rewrite A.parent_id = B to forge a cycle.
    let a = insert(&mut conn, Spec::root("a")).await;
    let b = insert(&mut conn, Spec::child(a, "b", 1)).await;
    diesel::update(wfx::table.find(a.as_uuid()))
        .set(wfx::parent_id.eq(Some(b.as_uuid())))
        .execute(&mut conn)
        .await
        .expect("forge cycle");

    let (status, body) = get_json(&app, &format!("/workflows/{a}/tree")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a malformed loop must not hang or 500"
    );
    assert_eq!(body["node_count"], 2, "AC: each execution_id appears once");
    assert_eq!(children_of(&body["root"]).len(), 1);
    assert!(
        children_of(&children_of(&body["root"])[0]).is_empty(),
        "the back-edge to the root is dropped"
    );
}

// ── Summary mode ─────────────────────────────────────────────────────────

#[tokio::test]
async fn summary_mode_returns_per_state_descendant_counts() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("agg")).await;
    let a = insert(&mut conn, Spec::child(root, "a", 1)).await;
    insert(&mut conn, Spec::child(root, "b", 2)).await;
    insert(&mut conn, Spec::child(root, "c", 3).in_state("FAILED")).await;
    insert(&mut conn, Spec::child(a, "d", 4).in_state("COMPLETED")).await;

    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree?summary=true")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total_descendants"], 4);
    assert_eq!(body["counts"]["running"], 2);
    assert_eq!(body["counts"]["failed"], 1);
    assert_eq!(body["counts"]["completed"], 1);
    // AC: every known state key present even at zero.
    assert_eq!(body["counts"]["cancelled"], 0);
    assert_eq!(body["counts"]["timed_out"], 0);
    assert_eq!(body["counts"]["terminated"], 0);
    // The roll-up must NOT transfer the full tree.
    assert!(
        body["root"]["children"].is_null(),
        "summary mode must not embed the tree"
    );
    assert_eq!(body["root"]["execution_id"], root.to_string());
    assert_eq!(body["root"]["state"], "RUNNING");
}

// ── Success metric ───────────────────────────────────────────────────────

#[tokio::test]
async fn success_metric_depth_six_two_hundred_nodes_returns_in_one_call() {
    // Issue #621 success metric: a depth ≤ 6, ≤ 200-execution tree returns
    // complete in ONE request. (The p95 < 500 ms budget is what the batched
    // `parent_id = ANY($1)` frontier query buys; a per-parent walk would be
    // ~200 queries per shard here.)
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;

    let root = insert(&mut conn, Spec::root("perf")).await;
    // 6 levels; ~200 nodes total.
    let mut frontier = vec![root];
    let mut total = 1usize;
    let mut offset = 0i64;
    for _ in 0..6 {
        let mut next = Vec::new();
        for parent in &frontier {
            for _ in 0..2 {
                if total >= 200 {
                    break;
                }
                offset += 1;
                let child = insert(
                    &mut conn,
                    Spec::child(*parent, &format!("n{offset}"), offset),
                )
                .await;
                next.push(child);
                total += 1;
            }
        }
        frontier = next;
        if total >= 200 {
            break;
        }
    }

    let started = std::time::Instant::now();
    let (status, body) = get_json(&app, &format!("/workflows/{root}/tree")).await;
    let elapsed = started.elapsed();

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["truncated"], false,
        "must fit inside the default bounds"
    );
    assert_eq!(
        body["node_count"].as_u64().expect("node_count"),
        total as u64,
        "the COMPLETE tree is returned in one call"
    );
    // Generous vs. the 500 ms p95 target, because this is a debug build on
    // shared CI hardware. It guards against an O(nodes × shards) regression,
    // not the production budget.
    assert!(
        elapsed.as_secs() < 5,
        "one call took {elapsed:?}; a per-parent walk regression is the usual cause"
    );
}

/// The API router and the Vantage router of one state.
fn build_app_with_ui(pool: HarvestDbPool, router: ShardRouter) -> (HarvestApiApp, HarvestApiApp) {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(pool);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("lineage-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        router,
    ));
    (
        harvest_api_router(api_state.clone()),
        autumn_harvest_plugin::harvest_ui_router(api_state),
    )
}

/// The body of a `GET` of `uri` on `app` as text.
async fn get_text(app: &HarvestApiApp, uri: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header("x-harvest-admin", "true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// Add a relay row on `conn` for `child` of `parent`, with the target shard
/// `target`.
async fn insert_pending_start_on(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    child: ExecutionId,
    target: i32,
) {
    use autumn_harvest::schema::harvest_cross_shard_children as relay;

    diesel::insert_into(relay::table)
        .values(&autumn_harvest::models::NewCrossShardChildRow {
            child_exec_id: child.as_uuid(),
            parent_exec_id: parent.as_uuid(),
            target_shard: target,
            status: "PENDING_START".to_owned(),
            parent_close_policy: None,
            workflow_name: "child_wf".to_owned(),
            child_spec: json!({}),
        })
        .execute(conn)
        .await
        .expect("insert the relay row");
}

/// A children page asks the target shard of each relay row for the run of
/// its child. A target shard outside the expected shards of the page, such
/// as a shard that this node has no pool for, cannot answer. The relay row
/// stays, and the page is partial and names that shard. Before the fix the
/// page dropped that error and answered complete. Postgres only: a SQLite
/// slot that no file serves reads as an absent child.
#[tokio::test]
async fn a_children_page_names_a_target_shard_outside_the_expected_set() {
    let (admin, _guard) = setup_server().await;
    let (app, mut conn) = single_shard_app(&admin).await;
    let root = insert(&mut conn, Spec::root("root")).await;
    let child = ExecutionId::new_for_shard(ShardId::new(7));
    insert_pending_start_on(&mut conn, root, child, 7).await;

    let (status, page) = get_json(&app, &format!("/workflows/{root}/children")).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["status"], "partial", "{page}");
    let unavailable: Vec<i64> = page["unavailable_shards"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|shard| shard["shard_id"].as_i64())
        .collect();
    assert_eq!(unavailable, [7], "{page}");
    assert_eq!(item(&page, child)["status"], "PendingStart", "{page}");
}

/// Add `count` relay rows of `root` on `conn0` whose children shard 1 holds
/// already, with no parent link, so no child read lists them.
async fn held_backlog(
    conn0: &mut AsyncPgConnection,
    conn1: &mut AsyncPgConnection,
    root: ExecutionId,
    count: i64,
) {
    let base = Timestamp::now() - SignedDuration::from_hours(1);
    for n in 0..count {
        let name = format!("held-{root}-{n}");
        let child = ExecutionId::new_for_shard(ShardId::new(1));
        insert_pending_start_at(
            conn0,
            root,
            child.as_uuid(),
            base + SignedDuration::from_secs(n),
        )
        .await;
        insert_as(
            conn1,
            child,
            Spec {
                parent: None,
                ..Spec::child(root, &name, n - 100).on_shard(1)
            },
        )
        .await;
    }
}

/// A children page reads at most `MAX_PENDING_WINDOWS` windows of relay
/// rows from one shard. Each relay row here belongs to a child that shard 1
/// holds, and `?status=PendingStart` leaves each such run out, so no row
/// fills the window. A page of one child reads two rows a window. A
/// backlog of more than eight windows makes the page stop at the cap, and
/// the page is partial with the reason of the cap. A smaller backlog stays
/// complete. Twin of the SQLite `a_relay_backlog_past_the_window_cap_marks_the_page_partial`.
#[tokio::test]
async fn a_relay_backlog_past_the_window_cap_marks_the_page_partial() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_c0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_c1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");
    let small = insert(&mut conn0, Spec::root("small")).await;
    held_backlog(&mut conn0, &mut conn1, small, 6).await;
    let large = insert(&mut conn0, Spec::root("large")).await;
    held_backlog(&mut conn0, &mut conn1, large, 20).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, whole) = get_json(
        &app,
        &format!("/workflows/{small}/children?status=PendingStart&limit=1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{whole}");
    assert_eq!(whole["status"], "complete", "{whole}");
    assert_eq!(item_ids(&whole), [] as [String; 0], "{whole}");

    let (status, capped) = get_json(
        &app,
        &format!("/workflows/{large}/children?status=PendingStart&limit=1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{capped}");
    assert_eq!(capped["status"], "partial", "{capped}");
    assert_eq!(capped["unavailable_shards"][0]["shard_id"], 0, "{capped}");
    assert!(
        capped["unavailable_shards"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("relay backlog")),
        "{capped}"
    );
    assert_eq!(item_ids(&capped), [] as [String; 0], "{capped}");

    // A deep read stops at the same cap.
    let (status, deep) = get_json(
        &app,
        &format!("/workflows/{large}/children?status=PendingStart&limit=1&depth=1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deep}");
    assert_eq!(deep["status"], "partial", "{deep}");
}

/// The stack, the diagnosis and the UI detail of a run list its open
/// children from every shard. A child on another shard than its parent
/// shows, and so does a relay row that waits for its start. Before the fix
/// each read asked the shard of the run only. Twin of the SQLite
/// `the_stack_diagnosis_and_detail_list_children_in_other_slot_files`.
#[tokio::test]
async fn the_stack_diagnosis_and_detail_list_children_on_other_shards() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_o0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_o1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");
    let root = insert(&mut conn0, Spec::root("root")).await;
    let away = insert(&mut conn1, Spec::child(root, "away", 1).on_shard(1)).await;
    let waiting = ExecutionId::new_for_shard(ShardId::new(1));
    insert_pending_start_on(&mut conn0, root, waiting, 1).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let (app, ui) = build_app_with_ui(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, stack) = get_json(&app, &format!("/workflows/{root}/stack")).await;
    assert_eq!(status, StatusCode::OK, "{stack}");
    let listed: BTreeMap<String, String> = stack["pending_child_workflows"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|child| {
            (
                child["child_exec_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                child["state"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        listed.get(&away.to_string()).map(String::as_str),
        Some("RUNNING"),
        "{stack}"
    );
    assert_eq!(
        listed.get(&waiting.to_string()).map(String::as_str),
        Some("PENDING_START"),
        "{stack}"
    );
    assert_eq!(listed.len(), 2, "{stack}");

    let (status, diagnosis) = get_json(&app, &format!("/workflows/{root}/diagnose")).await;
    assert_eq!(status, StatusCode::OK, "{diagnosis}");
    assert_eq!(
        diagnosis["blocked_on"]["type"], "pending_child",
        "{diagnosis}"
    );

    let (status, page) = get_text(&ui, &format!("/workflows/{root}")).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert!(
        page.contains(&away.to_string()),
        "the detail lists the child"
    );
}

/// A relay row can still wait when its child ended, for example when the
/// relay created the child but could not mark its row. The stack and the
/// diagnosis list open children only, so they leave that child out. The
/// row must not bring it back as `PENDING_START`. Twin of the SQLite
/// `the_stack_leaves_out_an_ended_child_whose_relay_row_waits`.
#[tokio::test]
async fn the_stack_leaves_out_an_ended_child_whose_relay_row_waits() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_e0")).await;
    let url1 = create_shard_db(&admin, &unique("lineage_e1")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let mut conn1 = AsyncPgConnection::establish(&url1).await.expect("shard 1");
    let root = insert(&mut conn0, Spec::root("root")).await;
    let ended = insert(
        &mut conn1,
        Spec::child(root, "ended", 1)
            .on_shard(1)
            .in_state("COMPLETED"),
    )
    .await;
    insert_pending_start_on(&mut conn0, root, ended, 1).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(ShardId::new(1), build_pool(&url1));
    let app = build_app(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0, 1]),
    );

    let (status, stack) = get_json(&app, &format!("/workflows/{root}/stack")).await;
    assert_eq!(status, StatusCode::OK, "{stack}");
    assert_eq!(
        stack["pending_child_workflows"],
        json!([]),
        "the ended child is not open: {stack}"
    );
    let (status, diagnosis) = get_json(&app, &format!("/workflows/{root}/diagnose")).await;
    assert_eq!(status, StatusCode::OK, "{diagnosis}");
    assert_ne!(
        diagnosis["blocked_on"]["type"], "pending_child",
        "{diagnosis}"
    );
}

/// The stack, the diagnosis and the UI detail each read the children of a
/// run from every shard. Each such read takes a connection of each shard.
/// With a pool of one connection, a handler that held its own connection
/// over that read would wait for itself. Each read must answer.
#[tokio::test]
async fn the_child_reads_answer_with_a_pool_of_one_connection() {
    let (admin, _guard) = setup_server().await;
    let url0 = create_shard_db(&admin, &unique("lineage_p0")).await;
    let mut conn0 = AsyncPgConnection::establish(&url0).await.expect("shard 0");
    let root = insert(&mut conn0, Spec::root("root")).await;
    let child = insert(&mut conn0, Spec::child(root, "child", 1)).await;

    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url0);
    let pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool should build");
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool);
    let (app, ui) = build_app_with_ui(
        HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0))),
        router_for(&[0]),
    );

    let wait = std::time::Duration::from_secs(20);
    for path in ["stack", "diagnose"] {
        let (status, body) =
            tokio::time::timeout(wait, get_json(&app, &format!("/workflows/{root}/{path}")))
                .await
                .unwrap_or_else(|_| panic!("the {path} read waited for its own connection"));
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    let (status, page) = tokio::time::timeout(wait, get_text(&ui, &format!("/workflows/{root}")))
        .await
        .expect("the detail read waited for its own connection");
    assert_eq!(status, StatusCode::OK, "{page}");
    assert!(
        page.contains(&child.to_string()),
        "the detail lists the child"
    );
}
