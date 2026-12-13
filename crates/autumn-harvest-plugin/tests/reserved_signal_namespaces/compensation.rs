//! The post-terminal undo route (issue #3049).
//!
//! `POST /workflows/{id}/agent-compensation` is the only management API
//! route that starts `agent_compensation` or sends `undo_request:tree`. It
//! calls signal-with-start with `AllowDuplicate`, so a request attaches to
//! the run of the tree that is in flight. It needs the answer grant, and it
//! stamps the audit actor as `requested_by`. Each request writes one
//! `workflow.agent_answer` row. The rows come from section 9 of
//! `docs/design/DESIGN-2972-3-compensation.md`.

use super::answers::StoredSignal;
use super::*;

use autumn_harvest::audit::{AGENT_COMPENSATION_ROUTE, OP_WORKFLOW_AGENT_ANSWER};
use autumn_harvest_agent::reversibility::{
    MAX_CALL_ID_BYTES, MAX_QUEUED_CALLS, NOT_ROOT, UNDO_REQUEST_TREE, compensation_workflow_id,
};
use autumn_harvest_plugin::api::{INVALID_UNDO_REQUEST, UNDECODABLE_ANSWER};

/// The route of the root `root`.
fn compensation_uri(root: &str) -> String {
    format!("/workflows/{root}/agent-compensation")
}

/// A request to undo the call `w1` of `exec`, with a forged actor.
fn tree_request(exec: &str) -> Value {
    json!({
        "calls": [{"exec": exec, "step": 1, "call_id": "w1"}],
        "requested_by": "forger",
    })
}

impl Fixture {
    /// The runs of the compensation of the tree of `root`.
    async fn compensation_runs(&self, root: &str) -> Vec<ExecutionId> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Uuid)]
            id: uuid::Uuid,
        }
        let mut conn = self.conn().await;
        diesel::sql_query(
            "SELECT id FROM harvest_workflow_executions \
             WHERE workflow_name = $1 AND workflow_id = $2 ORDER BY started_at, id",
        )
        .bind::<diesel::sql_types::Text, _>(AGENT_COMPENSATION_WORKFLOW)
        .bind::<diesel::sql_types::Text, _>(compensation_workflow_id(root))
        .load::<Row>(&mut conn)
        .await
        .expect("the compensation runs")
        .into_iter()
        .map(|row| ExecutionId::from_uuid(row.id))
        .collect()
    }

    /// Seed a terminal child run of `parent`.
    async fn seed_child(&self, parent: ExecutionId, workflow_id: &str) -> ExecutionId {
        let exec_id = self.seed_run(SWS_WORKFLOW, workflow_id, "COMPLETED").await;
        let mut conn = self.conn().await;
        diesel::sql_query("UPDATE harvest_workflow_executions SET parent_id = $1 WHERE id = $2")
            .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut conn)
            .await
            .expect("link the child");
        exec_id
    }
}

/// Assert a `400` of the route with the error code `code`.
fn assert_bad_request(status: StatusCode, body: &Value, code: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error_code"], code, "{body}");
    assert!(body["error"].is_string(), "{body}");
}

/// The route needs the answer grant: a `mutate` token gets `403` before
/// the handler runs. Each of these gets a refusal with one failed row: a
/// malformed id, an unknown root and a child root. So does a request that
/// does not decode or names no valid call. No compensation starts.
#[tokio::test]
async fn the_compensation_route_needs_the_grant_and_a_valid_request() {
    let fixture = Fixture::new().await;
    let tag = uuid::Uuid::new_v4();
    let root_id = fixture
        .seed_run(SWS_WORKFLOW, &format!("root-{tag}"), "COMPLETED")
        .await;
    let root = root_id.to_string();
    let child = fixture
        .seed_child(root_id, &format!("child-{tag}"))
        .await
        .to_string();

    let mutate = &fixture.callers[0];
    let uri = compensation_uri(&root);
    let (status, body) = fixture
        .send(Call::new(&uri, tree_request(&root), mutate))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        fixture
            .rows(mutate.actor(), OP_WORKFLOW_AGENT_ANSWER)
            .await
            .is_empty(),
        "the scope layer refuses before the handler runs"
    );

    let admin = &fixture.callers[1];
    let before = fixture.failed_rows(admin.actor()).await.len();
    let (status, body) = fixture
        .send(Call::new(
            &compensation_uri("not-a-run"),
            tree_request(&root),
            admin,
        ))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let unknown = ExecutionId::new_for_shard(ShardId::new(0)).to_string();
    let (status, body) = fixture
        .send(Call::new(
            &compensation_uri(&unknown),
            tree_request(&unknown),
            admin,
        ))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, body) = fixture
        .send(Call::new(
            &compensation_uri(&child),
            tree_request(&child),
            admin,
        ))
        .await;
    assert_bad_request(status, &body, NOT_ROOT);

    for payload in [
        json!("undo"),
        json!([1]),
        json!({"calls": "w1"}),
        json!({"calls": [{"exec": root, "step": -1, "call_id": "w1"}]}),
        json!({"calls": [], "requested_by": 7}),
    ] {
        let (status, body) = fixture.send(Call::new(&uri, payload.clone(), admin)).await;
        assert_bad_request(status, &body, UNDECODABLE_ANSWER);
    }
    let too_many: Vec<Value> = (0..=MAX_QUEUED_CALLS)
        .map(|n| json!({"exec": root, "step": n, "call_id": format!("w{n}")}))
        .collect();
    for payload in [
        json!({}),
        json!({"calls": []}),
        json!({"calls": [{"exec": "not-a-run", "step": 1, "call_id": "w1"}]}),
        json!({"calls": [{"exec": root, "step": 1, "call_id": ""}]}),
        json!({"calls": [{"exec": root, "step": 1, "call_id": "x".repeat(MAX_CALL_ID_BYTES + 1)}]}),
        json!({ "calls": too_many }),
    ] {
        let (status, body) = fixture.send(Call::new(&uri, payload, admin)).await;
        assert_bad_request(status, &body, INVALID_UNDO_REQUEST);
    }

    let failed = fixture.failed_rows(admin.actor()).await;
    assert_eq!(failed.len(), before + 14, "one failed row per refusal");
    for row in &failed[..14] {
        assert_eq!(row.operation, OP_WORKFLOW_AGENT_ANSWER, "{row:?}");
        assert!(
            row.route_or_command.ends_with("/agent-compensation"),
            "{row:?}"
        );
    }
    for tree in [&root, &child, &unknown] {
        assert!(
            fixture.compensation_runs(tree).await.is_empty(),
            "no compensation starts"
        );
    }
}

/// The route starts the compensation of the tree, and a second request
/// attaches to the same run. Each request records the calls and the audit
/// actor as `requested_by`, over the value that the client sent. Each
/// writes one succeeded `workflow.agent_answer` row.
#[tokio::test]
async fn the_compensation_route_starts_one_run_per_tree_and_stamps_the_actor() {
    let fixture = Fixture::new().await;
    let tag = uuid::Uuid::new_v4();
    let root_id = fixture
        .seed_run(SWS_WORKFLOW, &format!("root-{tag}"), "COMPLETED")
        .await;
    let root = root_id.to_string();
    let uri = compensation_uri(&root);

    let mut expected = Vec::new();
    let mut started = None;
    for (n, caller) in fixture.callers[1..].iter().enumerate() {
        let before = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
        let mut sent = tree_request(&root);
        sent["extra"] = json!(1);
        let (status, body) = fixture.send(Call::new(&uri, sent, caller)).await;
        let fresh = n == 0;
        let code = if fresh {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        };
        assert_eq!(status, code, "{body}");
        assert_eq!(body["workflow_name"], AGENT_COMPENSATION_WORKFLOW, "{body}");
        assert_eq!(
            body["workflow_id"],
            compensation_workflow_id(&root),
            "{body}"
        );
        assert_eq!(body["started_fresh"], json!(fresh), "{body}");
        assert_eq!(body["signal_delivered"], json!(true), "{body}");
        let exec = body["execution_id"].as_str().expect("an id").to_string();
        assert_eq!(started.get_or_insert_with(|| exec.clone()), &exec);
        expected.push(StoredSignal {
            name: UNDO_REQUEST_TREE.to_string(),
            payload: json!({
                "calls": [{"exec": root, "step": 1, "call_id": "w1"}],
                "requested_by": caller.actor(),
            }),
            key: None,
        });

        let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
        assert_eq!(rows.len(), before.len() + 1, "one row per request");
        let row = rows.first().expect("one row per request");
        assert_eq!(row.status, STATUS_SUCCEEDED, "{row:?}");
        assert_eq!(row.target_id.as_deref(), Some(exec.as_str()), "{row:?}");
        assert_eq!(row.route_or_command, AGENT_COMPENSATION_ROUTE, "{row:?}");
    }

    let runs = fixture.compensation_runs(&root).await;
    assert_eq!(runs.len(), 1, "one serializer per tree");
    let run = runs[0];
    assert_eq!(Some(run.to_string()), started);
    assert_eq!(fixture.signals(run).await, expected);
    let input = fixture
        .count(&format!(
            "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
             WHERE id = '{run}' AND input = '{{\"root\": \"{root}\"}}'::jsonb"
        ))
        .await;
    assert_eq!(input, 1, "the input names the root only");
}

/// The compensation run goes to the queue of the root. Only a worker of
/// that queue holds the app tools and the undo source of the tree.
#[tokio::test]
async fn the_compensation_run_takes_the_queue_of_the_root() {
    let fixture = Fixture::new().await;
    let tag = uuid::Uuid::new_v4();
    let root_id = fixture
        .seed_run(SWS_WORKFLOW, &format!("root-{tag}"), "COMPLETED")
        .await;
    let queue = format!("agents-{tag}");
    let mut conn = fixture.conn().await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET queue_name = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Text, _>(&queue)
        .bind::<diesel::sql_types::Uuid, _>(root_id.as_uuid())
        .execute(&mut conn)
        .await
        .expect("move the root to its queue");
    drop(conn);
    let root = root_id.to_string();
    let caller = &fixture.callers[1];
    let (status, body) = fixture
        .send(Call::new(
            &compensation_uri(&root),
            tree_request(&root),
            caller,
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let runs = fixture.compensation_runs(&root).await;
    assert_eq!(runs.len(), 1);
    let on_queue = fixture
        .count(&format!(
            "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
             WHERE id = '{}' AND queue_name = '{queue}'",
            runs[0]
        ))
        .await;
    assert_eq!(on_queue, 1, "the run takes the queue of the root");
}

/// A generic ingress never sends `undo_request:tree`, and never starts or
/// attaches the compensation. The route then starts it. A forge on the
/// signal route, the by-id signal route and signal-with-start each gets
/// `403`, and the run holds the route signal only.
#[tokio::test]
async fn a_generic_forge_never_reaches_the_compensation_run() {
    let fixture = Fixture::new().await;
    let tag = uuid::Uuid::new_v4();
    let root = fixture
        .seed_run(SWS_WORKFLOW, &format!("root-{tag}"), "COMPLETED")
        .await
        .to_string();
    let admin = &fixture.callers[1];
    let (status, body) = fixture
        .send(Call::new(
            &compensation_uri(&root),
            tree_request(&root),
            admin,
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let run = fixture.compensation_runs(&root).await[0];
    let id = compensation_workflow_id(&root);
    let forged = tree_request(&root);

    for caller in &fixture.callers {
        let signal = format!("/workflows/{run}/signal/{UNDO_REQUEST_TREE}");
        let by_id = format!(
            "/workflows/by-id/{AGENT_COMPENSATION_WORKFLOW}/{id}/signal/{UNDO_REQUEST_TREE}"
        );
        for uri in [signal, by_id] {
            let (status, body) = fixture.send(Call::new(&uri, forged.clone(), caller)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
            assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE, "{body}");
        }
        for (workflow, signal_name) in [
            (AGENT_COMPENSATION_WORKFLOW, UNDO_REQUEST_TREE),
            (AGENT_COMPENSATION_WORKFLOW, "order_event"),
            (SWS_WORKFLOW, UNDO_REQUEST_TREE),
        ] {
            let uri = format!("/workflows/{workflow}/signal-with-start");
            let body = json!({
                "workflow_id": id,
                "signal_name": signal_name,
                "signal_payload": forged,
                "id_reuse_policy": "allow_duplicate",
            });
            let (status, body) = fixture.send(Call::new(&uri, body, caller)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
        }
    }
    assert_eq!(fixture.compensation_runs(&root).await, [run]);
    assert_eq!(fixture.signals(run).await.len(), 1, "the route signal only");
    assert_eq!(fixture.runs_of(&id).await, 0, "no run of another type");
}
