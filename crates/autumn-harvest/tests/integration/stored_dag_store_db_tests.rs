#![cfg(feature = "db")]
//! The Postgres store of stored DAG definitions (issue #3202).
//!
//! A version is immutable and keyed by its content hash. The active pointer
//! moves by a compare-and-swap under an advisory lock on the name, and each
//! move adds one log row. The `SQLite` twin is
//! `crates/autumn-harvest-sqlite/tests/integration/stored_dags.rs`.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres.
//! Otherwise each test starts its own container.

use autumn_harvest::stored_dag::store::{
    ActivateOutcome, Expected, PublishOutcome, activate_dag_definition, active_dag_definition,
    active_dag_definitions, dag_definition_activations, get_dag_definition, list_dag_definitions,
    publish_dag_definition,
};
use autumn_harvest::stored_dag::{ActivityCatalog, CheckedDag, check_document};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::json;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().into_bytes())
        .with_tag("16")
        .start()
        .await
        .expect("start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url).await.expect("connect")
}

/// A unique DAG name, so that tests can share one database.
fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

/// A one-node document for `name` that runs `activity`.
fn checked(name: &str, activity: &str) -> CheckedDag {
    let text = json!({ "harvest_dag": 1, "name": name, "tasks": [{ "activity": activity }] });
    let catalog = ActivityCatalog::from_names(["v1", "v2", "v3"]);
    check_document(&text.to_string(), &catalog).expect("valid document")
}

#[tokio::test]
async fn publish_is_idempotent_by_hash() {
    let (url, _container) = setup_db().await;
    let mut conn = connect(&url).await;
    let name = unique("publish");
    let dag = checked(&name, "v1");

    let first = publish_dag_definition(&mut conn, &dag, "alice")
        .await
        .unwrap();
    assert_eq!(first, PublishOutcome::Stored);
    let again = publish_dag_definition(&mut conn, &dag, "bob")
        .await
        .unwrap();
    assert_eq!(again, PublishOutcome::AlreadyStored);

    let rows = list_dag_definitions(&mut conn, &name).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].published_by, "alice", "the first publisher stays");
    assert_eq!(rows[0].hash, dag.hash());
    assert_eq!(rows[0].document, dag.canonical_json());
    assert_eq!(rows[0].schema_version, 1);
    assert_eq!(rows[0].parse_document().unwrap(), *dag.document());
    let got = get_dag_definition(&mut conn, &name, dag.hash())
        .await
        .unwrap();
    assert_eq!(got, Some(rows[0].clone()));
    let missing = get_dag_definition(&mut conn, &name, &"0".repeat(64))
        .await
        .unwrap();
    assert_eq!(missing, None);
    assert!(
        active_dag_definition(&mut conn, &name)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn activation_is_a_compare_and_swap_with_a_log() {
    let (url, _container) = setup_db().await;
    let mut conn = connect(&url).await;
    let name = unique("cas");
    let a = checked(&name, "v1");
    let b = checked(&name, "v2");
    publish_dag_definition(&mut conn, &a, "ops").await.unwrap();
    publish_dag_definition(&mut conn, &b, "ops").await.unwrap();

    let unknown = "f".repeat(64);
    let c = &mut conn;
    assert_eq!(
        activate_dag_definition(c, &name, &unknown, Expected::Any, "ops")
            .await
            .unwrap(),
        ActivateOutcome::UnknownVersion
    );
    assert_eq!(
        activate_dag_definition(c, &name, a.hash(), Expected::Hash(b.hash()), "ops")
            .await
            .unwrap(),
        ActivateOutcome::Conflict { actual: None }
    );
    assert_eq!(
        activate_dag_definition(c, &name, a.hash(), Expected::Empty, "alice")
            .await
            .unwrap(),
        ActivateOutcome::Activated {
            from: None,
            epoch: 1
        }
    );
    assert_eq!(
        activate_dag_definition(c, &name, a.hash(), Expected::Any, "alice")
            .await
            .unwrap(),
        ActivateOutcome::Unchanged
    );
    assert_eq!(
        activate_dag_definition(c, &name, b.hash(), Expected::Empty, "bob")
            .await
            .unwrap(),
        ActivateOutcome::Conflict {
            actual: Some(a.hash().to_owned())
        }
    );
    assert_eq!(
        activate_dag_definition(c, &name, b.hash(), Expected::Hash(a.hash()), "bob")
            .await
            .unwrap(),
        ActivateOutcome::Activated {
            from: Some(a.hash().to_owned()),
            epoch: 2
        }
    );
    assert_eq!(
        activate_dag_definition(c, &name, a.hash(), Expected::Any, "carol")
            .await
            .unwrap(),
        ActivateOutcome::Activated {
            from: Some(b.hash().to_owned()),
            epoch: 3
        }
    );
    let active = active_dag_definition(c, &name).await.unwrap().unwrap();
    assert_eq!(active.hash, a.hash());

    let log = dag_definition_activations(c, &name).await.unwrap();
    let moves: Vec<(Option<&str>, &str, &str)> = log
        .iter()
        .map(|r| (r.from_hash.as_deref(), r.to_hash.as_str(), r.actor.as_str()))
        .collect();
    assert_eq!(
        moves,
        [
            (None, a.hash(), "alice"),
            (Some(a.hash()), b.hash(), "bob"),
            (Some(b.hash()), a.hash(), "carol"),
        ]
    );
    assert!(log.windows(2).all(|w| w[0].seq < w[1].seq));
}

#[tokio::test]
async fn a_version_of_another_name_is_unknown() {
    let (url, _container) = setup_db().await;
    let mut conn = connect(&url).await;
    let first = unique("first");
    let dag = checked(&first, "v1");
    publish_dag_definition(&mut conn, &dag, "ops")
        .await
        .unwrap();
    let outcome = activate_dag_definition(
        &mut conn,
        &unique("second"),
        dag.hash(),
        Expected::Any,
        "ops",
    )
    .await
    .unwrap();
    assert_eq!(outcome, ActivateOutcome::UnknownVersion);
}

#[tokio::test]
async fn of_racing_compare_and_swaps_exactly_one_moves_the_pointer() {
    let (url, _container) = setup_db().await;
    let mut setup = connect(&url).await;
    let name = unique("race");
    let base = checked(&name, "v1");
    let left = checked(&name, "v2");
    let right = checked(&name, "v3");
    for dag in [&base, &left, &right] {
        publish_dag_definition(&mut setup, dag, "ops")
            .await
            .unwrap();
    }
    activate_dag_definition(&mut setup, &name, base.hash(), Expected::Empty, "ops")
        .await
        .unwrap();

    let mut tasks = Vec::new();
    for round in 0..8 {
        let target = if round % 2 == 0 {
            left.hash().to_owned()
        } else {
            right.hash().to_owned()
        };
        let (url, name, from) = (url.clone(), name.clone(), base.hash().to_owned());
        tasks.push(tokio::spawn(async move {
            let mut conn = connect(&url).await;
            activate_dag_definition(&mut conn, &name, &target, Expected::Hash(&from), "racer")
                .await
                .unwrap()
        }));
    }
    let mut moved = 0;
    for task in tasks {
        match task.await.unwrap() {
            ActivateOutcome::Activated { epoch, .. } => {
                moved += 1;
                assert_eq!(epoch, 2);
            }
            ActivateOutcome::Conflict { .. } | ActivateOutcome::Unchanged => {}
            other @ ActivateOutcome::UnknownVersion => panic!("unexpected outcome {other:?}"),
        }
    }
    assert_eq!(moved, 1, "one compare-and-swap wins");
    assert_eq!(
        dag_definition_activations(&mut setup, &name)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn active_definitions_list_one_row_per_name() {
    let (url, _container) = setup_db().await;
    let mut conn = connect(&url).await;
    let names = [unique("zz_active"), unique("aa_active")];
    for name in &names {
        let dag = checked(name, "v1");
        publish_dag_definition(&mut conn, &dag, "ops")
            .await
            .unwrap();
        activate_dag_definition(&mut conn, name, dag.hash(), Expected::Any, "ops")
            .await
            .unwrap();
    }
    let listed: Vec<String> = active_dag_definitions(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.name)
        .filter(|n| names.contains(n))
        .collect();
    assert_eq!(listed, [names[1].clone(), names[0].clone()]);
}

#[tokio::test]
async fn the_guards_refuse_a_rewrite() {
    let (url, _container) = setup_db().await;
    let mut conn = connect(&url).await;
    let name = unique("guard");
    let dag = checked(&name, "v1");
    publish_dag_definition(&mut conn, &dag, "ops")
        .await
        .unwrap();
    activate_dag_definition(&mut conn, &name, dag.hash(), Expected::Any, "ops")
        .await
        .unwrap();

    let refused = |sql: String| {
        let url = url.clone();
        async move {
            let mut conn = connect(&url).await;
            diesel::sql_query(sql).execute(&mut conn).await.is_err()
        }
    };
    assert!(
        refused(format!(
            "UPDATE harvest_dag_definitions SET document = 'x' WHERE name = '{name}'"
        ))
        .await,
        "a version never changes"
    );
    assert!(
        refused(format!(
            "UPDATE harvest_dag_definition_activations SET actor = 'x' WHERE name = '{name}'"
        ))
        .await,
        "a log row never changes"
    );
    assert!(
        refused(format!(
            "INSERT INTO harvest_dag_definitions (name, hash, schema_version, document, published_by)
             VALUES ('{name}', 'NOT-A-HASH', 1, '{{}}', 'ops')"
        ))
        .await,
        "a hash is 64 lowercase hex digits"
    );
    assert!(
        refused(format!(
            "UPDATE harvest_dag_definition_heads SET active_hash = '{}' WHERE name = '{name}'",
            "e".repeat(64)
        ))
        .await,
        "the pointer stays on a stored version"
    );
    let active = active_dag_definition(&mut conn, &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.hash, dag.hash());
}

// ── A run on a real worker ──────────────────────────────────────────────────

#[autumn_harvest::prelude::activity]
#[allow(clippy::unused_async, reason = "an activity must be async")]
async fn sdw_fetch(_ctx: &autumn_harvest::ActivityContext) -> Result<serde_json::Value, String> {
    Ok(json!({ "items": [1, 2, 3] }))
}

#[autumn_harvest::prelude::activity]
#[allow(clippy::unused_async, reason = "an activity must be async")]
async fn sdw_echo(
    _ctx: &autumn_harvest::ActivityContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    Ok(json!({ "echo": input }))
}

/// Issue #3235: two nodes run one activity under their own ids on a Postgres
/// worker. Each node dispatches `<activity>@<id>`, and the worker resolves
/// the name to the registered activity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_runs_one_activity_in_two_nodes_with_ids() {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::stored_dag::{STORED_DAG_WORKFLOW, StoredDagStart, workflow_info};
    use autumn_harvest::worker::{HandlerRegistry, Worker};
    use autumn_harvest::{ExecutionId, StartWorkflowParams, start_or_load_workflow_execution};

    use crate::integration_e2e::{
        build_test_pool, load_history_from_url, runtime_config, spawn_test_worker,
        wait_for_execution_state_with_timeout,
    };

    let (url, _container) = setup_db().await;
    let queue = format!("sdw-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let text = json!({
        "harvest_dag": 1,
        "name": unique("twice"),
        "default_queue": queue,
        "tasks": [
            {"activity": "sdw_fetch"},
            {"id": "first", "activity": "sdw_echo", "input_from": "sdw_fetch"},
            {"id": "second", "activity": "sdw_echo",
             "with": {"n": "{{ first.echo.items.1 }}", "region": "{{ input.region }}"},
             "when": "first.echo.items.len() == 3"}
        ]
    });
    let catalog = ActivityCatalog::from_activity_infos(&[sdw_fetch_info(), sdw_echo_info()]);
    let dag = check_document(&text.to_string(), &catalog).expect("valid document");

    let registry = Arc::new(HandlerRegistry::new(
        vec![workflow_info()],
        vec![sdw_fetch_info(), sdw_echo_info()],
    ));
    let mut config = runtime_config("w-sdw", 2, 4, Duration::from_secs(10));
    config.queues = vec![queue.clone()];
    let handle = spawn_test_worker(
        Arc::new(Worker::new(config, registry).expect("worker")),
        build_test_pool(&url),
    );

    let start =
        StoredDagStart::new(dag.document().clone(), json!({"region": "eu"})).expect("start input");
    let mut conn = connect(&url).await;
    let exec_id = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams::new(
            STORED_DAG_WORKFLOW,
            &unique("sdw-run"),
            ExecutionId::new(),
            start.to_value().expect("start json"),
            &queue,
        ),
        None,
    )
    .await
    .expect("start")
    .exec_id;
    wait_for_execution_state_with_timeout(&url, exec_id, "COMPLETED", Duration::from_secs(30))
        .await;
    handle.abort();

    let history = load_history_from_url(&url, exec_id).await;
    let scheduled: Vec<String> = history
        .events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, .. } => Some(name.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        scheduled,
        ["sdw_fetch", "sdw_echo@first", "sdw_echo@second"]
    );
    let last = history.events.iter().rev().find_map(|event| match event {
        WorkflowEvent::ActivityCompleted { output, .. } => Some(output.clone()),
        _ => None,
    });
    assert_eq!(last, Some(json!({ "echo": { "n": 2, "region": "eu" } })));
}
