//! The wire revision of a decision row in the market.
//!
//! A driver publishes each decision with the lowest decider revision whose
//! verdict it settles. The claim of a decider of a lower revision skips the
//! row. So a decider of an older build never decides such a run. Its
//! driver needs values that the decider does not freeze. These are the
//! body admission, the slot admission, the frozen runs and the target
//! types.
//! Postgres has no market, so no wire test has a Postgres twin. A Postgres
//! workflow task goes only to a worker that can decide it.

// The `#[workflow]` macro needs an `async fn` and reads an unused input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::StartOptions;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// Completes at once.
#[workflow]
async fn rev_flow(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// A market on a fresh control database in `dir` that serves `remote`,
/// with its table.
async fn ready_market(dir: &std::path::Path) -> Market {
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// The decision of a fresh run of [`rev_flow`] on `remote`.
async fn decision() -> RemoteDecision {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&rev_flow_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let exec = rt
        .start_workflow_with_options("rev_flow", Value::Null, StartOptions::new().queue("remote"))
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();
    rt.take_remote_decisions().remove(0)
}

/// Whether the decider of this build claims a decision row.
async fn claims(market: &Market) -> bool {
    market
        .claim_decision(&["rev_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .is_some()
}

/// A driver of this build publishes its own revision. A decider of this
/// build claims the row.
#[tokio::test]
async fn a_decider_of_the_revision_claims_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let decision = decision().await;
    assert_eq!(decision.min_revision, DECIDER_REVISION);
    market.publish_decision(KEY, &decision).await.unwrap();
    assert!(claims(&market).await);
}

/// A driver of a later build needs a later revision. The decider of this
/// build skips the row, and the row stays `PENDING` for a newer decider.
#[tokio::test]
async fn a_decider_of_an_older_revision_skips_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let decision = RemoteDecision {
        min_revision: DECIDER_REVISION + 1,
        ..decision().await
    };
    market.publish_decision(KEY, &decision).await.unwrap();
    assert!(!claims(&market).await, "an older decider claims nothing");
    let row = market.rows_of(KEY).await.unwrap().remove(0);
    assert_eq!(row.state, "PENDING");
}

/// A row of a driver before revision 1 names no revision. Each decider
/// claims it, as before.
#[tokio::test]
async fn a_row_with_no_revision_is_claimed_by_each_decider() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let decision = RemoteDecision {
        min_revision: 0,
        ..decision().await
    };
    market.publish_decision(KEY, &decision).await.unwrap();
    let mut conn = market.conn().await.unwrap();
    diesel::sql_query("UPDATE harvest_fleet_tasks SET revision = NULL")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(claims(&market).await);
}

/// The open adds the `revision` column to a table of an older build.
#[tokio::test]
async fn the_open_adds_the_revision_column() {
    let dir = tempfile::tempdir().unwrap();
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!(
            "sqlite://{}",
            dir.path().join("control.db").display()
        )),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    let old_schema = SCHEMA_SQL.replace("    revision      BIGINT,\n", "");
    assert_ne!(old_schema, SCHEMA_SQL);
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(&old_schema).await.unwrap();
    assert!(!has_column(&mut conn, "revision").await.unwrap());
    drop(conn);
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    assert!(has_column(&mut conn, "revision").await.unwrap());
    drop(conn);
    market
        .publish_decision(KEY, &decision().await)
        .await
        .unwrap();
    assert!(claims(&market).await);
}
