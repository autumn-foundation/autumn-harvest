//! The claim order of the task market: priority, then the fair lag of the
//! key, then the publish time.
//!
//! The Postgres twins are `queue::tests::claim_orders_by_priority` and
//! `fairness_key_db_tests::fair_claim_matches_the_model_sequence`. The
//! fair test compares the market with the pure model `FairClock`, as the
//! Postgres test does.

use super::*;

use autumn_harvest::queue_fairness::FairClock;
use autumn_harvest_sqlite::ClaimOrder;

/// A market on a fresh control database in `dir` that serves `remote`.
/// `fair` turns on `WorkerConfig::fairness_keys`.
fn market(dir: &std::path::Path, fair: bool) -> Market {
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec!["remote".to_owned()],
        fairness_keys: fair,
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    Market::new(pool, &config)
}

/// A published task of the `remote` queue with `order`.
fn task(order: ClaimOrder) -> RemoteTask {
    RemoteTask {
        task_id: uuid::Uuid::new_v4().to_string(),
        exec_id: autumn_harvest::ExecutionId::new(),
        activity_id: autumn_harvest::ActivityExecId::new(),
        name: "far".to_owned(),
        queue: "remote".to_owned(),
        input: Value::Null,
        attempt: 0,
        reclaims: 0,
        max_attempts: 3,
        retry_policy: None,
        start_to_close_ms: None,
        schedule_to_close_at: None,
        schedule_to_start_at: None,
        heartbeat_timeout_ms: None,
        heartbeat_details: None,
        last_error: None,
        workflow_id: "w".to_owned(),
        workflow_type: "flow".to_owned(),
        tenant: None,
        context_headers: None,
        published_at: 0,
        builds: None,
        required_capabilities: None,
        result_offload_bytes: None,
        claim_order: order,
    }
}

/// The order of a row of `key` at `priority` with `weight`.
fn order(priority: i32, key: Option<&str>, weight: f64) -> ClaimOrder {
    ClaimOrder {
        priority,
        fairness_key: key.map(str::to_owned),
        weight,
    }
}

/// A claim filter of a process with no labels and no cost hold.
fn open() -> ClaimFilter<'static> {
    static LABELS: std::sync::LazyLock<HashMap<String, String>> =
        std::sync::LazyLock::new(HashMap::new);
    ClaimFilter {
        labels: &LABELS,
        cost_hold: None,
    }
}

/// Claim the next row, and return its task.
async fn claim_next(market: &Market) -> Option<RemoteTask> {
    market
        .claim(&["far".to_owned()], "serving", &open())
        .await
        .unwrap()
        .map(|claim| claim.task)
}

/// Publish `task`, one millisecond after the row before it, so the publish
/// time orders the rows.
async fn publish(market: &Market, task: &RemoteTask) {
    market.publish("slot-0", task).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
}

#[tokio::test]
async fn a_higher_priority_claims_first_and_the_publish_time_breaks_a_tie() {
    for fair in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), fair);
        market.ready().await.unwrap();
        let low = task(order(-1, None, 1.0));
        let normal_first = task(order(0, None, 1.0));
        let normal_second = task(order(0, None, 1.0));
        let critical = task(order(2, None, 1.0));
        for row in [&low, &normal_first, &normal_second, &critical] {
            publish(&market, row).await;
        }

        let mut claimed = Vec::new();
        while let Some(task) = claim_next(&market).await {
            claimed.push(task.task_id);
        }
        assert_eq!(
            claimed,
            [critical, normal_first, normal_second, low].map(|t| t.task_id),
            "fair = {fair}"
        );
    }
}

#[tokio::test]
async fn an_unfair_claim_ignores_the_keys() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), false);
    market.ready().await.unwrap();
    let rows: Vec<RemoteTask> = ["big", "big", "big", "small"]
        .into_iter()
        .map(|key| task(order(0, Some(key), 1.0)))
        .collect();
    for row in &rows {
        publish(&market, row).await;
    }
    let mut claimed = Vec::new();
    while let Some(task) = claim_next(&market).await {
        claimed.push(task.task_id);
    }
    assert_eq!(
        claimed,
        rows.iter().map(|t| t.task_id.clone()).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn a_fair_claim_follows_the_model_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), true);
    market.ready().await.unwrap();
    // A backlog of one key ahead of two others. `heavy` has weight 2.
    let mut backlog: Vec<(String, RemoteTask)> = Vec::new();
    for key in [
        "big", "big", "big", "big", "heavy", "heavy", "heavy", "small", "small",
    ] {
        let weight = if key == "heavy" { 2.0 } else { 1.0 };
        let row = task(order(0, Some(key), weight));
        publish(&market, &row).await;
        backlog.push((key.to_owned(), row));
    }

    let mut model = FairClock::default();
    let mut expected = Vec::new();
    let mut pending: Vec<(String, usize)> = backlog
        .iter()
        .enumerate()
        .map(|(due, (key, _))| (key.clone(), due))
        .collect();
    while !pending.is_empty() {
        let rows: Vec<(&str, usize)> = pending.iter().map(|(k, d)| (k.as_str(), *d)).collect();
        let index = model.pick_row(&rows).unwrap();
        let (key, due) = pending.remove(index);
        model.charge(&key, if key == "heavy" { 2.0 } else { 1.0 });
        expected.push(backlog[due].1.task_id.clone());
    }

    let mut claimed = Vec::new();
    while let Some(task) = claim_next(&market).await {
        claimed.push(task.task_id);
    }
    assert_eq!(claimed, expected);
    let keys: Vec<&str> = claimed
        .iter()
        .take(3)
        .map(|id| {
            backlog
                .iter()
                .find(|(_, row)| &row.task_id == id)
                .map(|(key, _)| key.as_str())
                .unwrap()
        })
        .collect();
    assert_eq!(
        keys,
        ["big", "heavy", "small"],
        "the claim turns between the keys"
    );
}

#[tokio::test]
async fn priority_beats_the_fair_lag() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), true);
    market.ready().await.unwrap();
    let first = task(order(0, Some("a"), 1.0));
    let urgent = task(order(1, Some("a"), 1.0));
    let other = task(order(0, Some("b"), 1.0));
    for row in [&first, &urgent, &other] {
        publish(&market, row).await;
    }
    // `a` claims first at the high priority, so it is in debt. The next
    // claim takes `b`, then the rest of `a`.
    let claimed: Vec<String> = [
        claim_next(&market).await,
        claim_next(&market).await,
        claim_next(&market).await,
    ]
    .into_iter()
    .map(|task| task.unwrap().task_id)
    .collect();
    assert_eq!(claimed, [urgent.task_id, other.task_id, first.task_id]);
}

#[tokio::test]
async fn an_idle_queue_forgets_its_fair_state() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), true);
    market.ready().await.unwrap();
    publish(&market, &task(order(0, Some("a"), 1.0))).await;
    claim_next(&market).await.unwrap();
    let mut conn = market.conn().await.unwrap();
    let count = |rows: Vec<CountRow>| rows.first().map_or(0, |row| row.n);
    let before: Vec<CountRow> =
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_fleet_fairness")
            .load(&mut conn)
            .await
            .unwrap();
    assert_eq!(count(before), 1);

    market.forget_idle_keys().await.unwrap();
    let after: Vec<CountRow> =
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_fleet_fairness")
            .load(&mut conn)
            .await
            .unwrap();
    assert_eq!(count(after), 0, "no pending row: every debt is forgiven");
}

#[tokio::test]
async fn a_republish_carries_a_new_priority() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), false);
    market.ready().await.unwrap();
    let older = task(order(0, None, 1.0));
    let newer = task(order(0, None, 1.0));
    publish(&market, &older).await;
    publish(&market, &newer).await;
    let raised = RemoteTask {
        claim_order: order(2, None, 1.0),
        ..newer.clone()
    };
    publish(&market, &raised).await;
    assert_eq!(claim_next(&market).await.unwrap().task_id, newer.task_id);
}

#[tokio::test]
async fn rows_that_do_not_fit_never_hide_a_later_fit() {
    // More rows than one page outrank the fit, and none fit this process.
    for fair in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), fair);
        market.ready().await.unwrap();
        let blocked = usize::try_from(CLAIM_PAGE).unwrap() * 2 + 3;
        for n in 0..blocked {
            let key = format!("k{}", n % 3);
            let row = RemoteTask {
                required_capabilities: Some("gpu = true".to_owned()),
                ..task(order(2, Some(&key), 1.0))
            };
            market.publish("slot-0", &row).await.unwrap();
        }
        let fit = task(order(-1, Some("k0"), 1.0));
        publish(&market, &fit).await;
        assert_eq!(
            claim_next(&market).await.map(|task| task.task_id),
            Some(fit.task_id),
            "fair = {fair}"
        );
    }
}

#[tokio::test]
async fn a_failed_fair_charge_keeps_the_claimed_row() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), true);
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    diesel::sql_query(
        "CREATE TRIGGER refuse_charge BEFORE INSERT ON harvest_fleet_fairness \
         BEGIN SELECT RAISE(ABORT, 'refused'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);
    let row = task(order(0, Some("a"), 1.0));
    publish(&market, &row).await;
    assert_eq!(claim_next(&market).await.unwrap().task_id, row.task_id);
}

#[tokio::test]
async fn the_sync_writes_the_task_priority_over_a_waiting_row() {
    // A priority update can land after the pass reads a task and before
    // its publish. The next sync then repairs the waiting row.
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path(), false);
    market.ready().await.unwrap();
    let older = task(order(0, None, 1.0));
    let newer = task(order(0, None, 1.0));
    publish(&market, &older).await;
    publish(&market, &newer).await;
    let rows = market.rows_of("slot-0").await.unwrap();
    let row = rows
        .iter()
        .find(|row| row.task_id == newer.task_id)
        .unwrap();
    let remote = RemoteRunning {
        key: row.key(),
        published_at: 0,
        schedule_to_start_at: None,
        schedule_to_close_at: None,
        builds: None,
        admitted: false,
        held: false,
        priority: Some(2),
    };
    market.refresh_builds(row, &remote).await.unwrap();
    assert_eq!(claim_next(&market).await.unwrap().task_id, newer.task_id);
}

/// One count.
#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}
