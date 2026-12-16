//! The agent answer routes (issue #2972).
//!
//! Each kind has an id route and a by-id route. A route takes a name under
//! a prefix of its own kind only. It decodes the payload as the answer type
//! of its kind, and it needs the answer grant. It stores a caller key under
//! `agent_answer:`, so a forger cannot claim the key of an answer first.

use super::*;

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use autumn_harvest::audit::OP_WORKFLOW_AGENT_ANSWER;
use autumn_harvest::worker::{Worker, WorkerRuntimeConfig};
use autumn_harvest::{HarvestBuilder, WorkerConfig};
use autumn_harvest_agent::postgres::{self as agents, PostgresAgents, RunState};
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentModel, AgentTask, BoxFuture, ChatRequest, ChatResponse,
    ContentPart, ErrorKind, FnTool, Rule, StopReason, TokenUsage, ToolEffect, ToolRules,
};
use autumn_harvest_plugin::api::{
    ANSWER_KIND_MISMATCH, UNDECODABLE_ANSWER, agent_answer_idempotency_key,
};

/// How long a test waits for the agent worker.
pub const LIMIT: Duration = Duration::from_secs(60);

/// The approval payload that releases a call.
pub fn approve() -> Value {
    json!({"verdict": "approve"})
}

/// The authorization payload that ends a connect wait.
fn connected() -> Value {
    json!({"outcome": "connected"})
}

/// The id form of the answer route of `kind`.
pub fn answer_uri(exec: &str, kind: &str, name: &str) -> String {
    format!("/workflows/{exec}/agent-answers/{kind}/{name}")
}

/// The by-id form of the answer route of `kind`.
pub fn answer_by_id_uri(workflow_name: &str, workflow_id: &str, kind: &str, name: &str) -> String {
    format!("/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/{kind}/{name}")
}

/// One stored signal row.
#[derive(Debug, PartialEq, Eq)]
pub struct StoredSignal {
    pub name: String,
    pub payload: Value,
    pub key: Option<String>,
}

impl Fixture {
    /// The signal rows of `exec_id`, oldest first.
    pub async fn signals(&self, exec_id: ExecutionId) -> Vec<StoredSignal> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Text)]
            signal_name: String,
            #[diesel(sql_type = diesel::sql_types::Text)]
            payload: String,
            #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
            idempotency_key: Option<String>,
        }
        let mut conn = self.conn().await;
        diesel::sql_query(
            "SELECT signal_name, payload::text AS payload, idempotency_key \
             FROM harvest_signals WHERE workflow_exec_id = $1 ORDER BY received_at, id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .load::<Row>(&mut conn)
        .await
        .expect("signal rows")
        .into_iter()
        .map(|row| StoredSignal {
            name: row.signal_name,
            payload: serde_json::from_str(&row.payload).expect("a JSON payload"),
            key: row.idempotency_key,
        })
        .collect()
    }

    /// The business id of the run `exec_id`.
    pub async fn workflow_id(&self, exec_id: ExecutionId) -> String {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Text)]
            workflow_id: String,
        }
        let mut conn = self.conn().await;
        diesel::sql_query("SELECT workflow_id FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .get_result::<Row>(&mut conn)
            .await
            .expect("the run row")
            .workflow_id
    }
}

/// Assert a `400` of an answer route under `code`.
pub fn assert_bad_answer(status: StatusCode, body: &Value, code: &str, kind: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error_code"], code, "{body}");
    assert_eq!(body["answer_kind"], kind, "{body}");
    assert!(body["error"].is_string(), "{body}");
}

/// The approval route refuses a name that is not under `tool_approval:`
/// with `400`. That holds for an unreserved name and for a reserved name of
/// another kind. An undecodable `Approval` gets `400` too. No signal lands,
/// and each refusal writes one failed `workflow.agent_answer` row.
#[tokio::test]
async fn the_approval_route_refuses_a_wrong_name_and_an_undecodable_payload() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "answer-1", "RUNNING").await;
    let exec = exec_id.to_string();
    let admin = &fixture.callers[1];

    let wrong_names = [
        "order_event",
        "tool_approvals",
        "Tool_Approval:0:0:c1",
        "tool_authorization:0:0:0:c1",
        "undo_authorization:0:c1",
        "tool_reconcile:0:c1",
        "tool_undo:0:c1",
        "undo_request:0:c1",
        "tool_demotion:clear",
    ];
    for name in wrong_names {
        let before = fixture.failed_rows(admin.actor()).await.len();
        let uri = answer_uri(&exec, "approval", name);
        let (status, body) = fixture.send(Call::new(&uri, approve(), admin)).await;
        assert_bad_answer(status, &body, ANSWER_KIND_MISMATCH, "approval");
        assert_one_row_of(
            &fixture,
            admin.actor(),
            before,
            &Refused {
                code: ANSWER_KIND_MISMATCH,
                operation: OP_WORKFLOW_AGENT_ANSWER,
                target_type: TARGET_WORKFLOW,
                target_id: Some(&exec),
            },
        )
        .await;
    }

    let undecodable = [
        json!({}),
        json!({"verdict": "maybe"}),
        json!({"verdict": "edit"}),
        json!({"outcome": "connected"}),
        json!("approve"),
    ];
    for payload in undecodable {
        let before = fixture.failed_rows(admin.actor()).await.len();
        let uri = answer_uri(&exec, "approval", "tool_approval:0:0:c1");
        let (status, body) = fixture.send(Call::new(&uri, payload.clone(), admin)).await;
        assert_bad_answer(status, &body, UNDECODABLE_ANSWER, "approval");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|m| m.contains("Approval")),
            "{payload}: {body}"
        );
        assert_one_row_of(
            &fixture,
            admin.actor(),
            before,
            &Refused {
                code: UNDECODABLE_ANSWER,
                operation: OP_WORKFLOW_AGENT_ANSWER,
                target_type: TARGET_WORKFLOW,
                target_id: Some(&exec),
            },
        )
        .await;
    }

    // The authorization route refuses an approval name and an Approval.
    let uri = answer_uri(&exec, "authorization", "tool_approval:0:0:c1");
    let (status, body) = fixture.send(Call::new(&uri, connected(), admin)).await;
    assert_bad_answer(status, &body, ANSWER_KIND_MISMATCH, "authorization");
    let uri = answer_uri(&exec, "authorization", "tool_authorization:0:0:0:c1");
    let (status, body) = fixture.send(Call::new(&uri, approve(), admin)).await;
    assert_bad_answer(status, &body, UNDECODABLE_ANSWER, "authorization");

    assert_eq!(fixture.signals(exec_id).await, vec![], "no signal lands");
}

/// The answer routes refuse a `mutate` token with `403` and admit an
/// `admin` token and an admin session. Each answer lands under its exact
/// name with its decoded payload. Each request writes one
/// `workflow.agent_answer` row that names the actor and the signal name.
#[tokio::test]
async fn the_answer_routes_need_the_answer_grant() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-2", "RUNNING").await;
    let exec = exec_id.to_string();
    let mutate = &fixture.callers[0];

    let cases = [
        ("approval", "tool_approval:0:0:c1", approve()),
        ("authorization", "tool_authorization:0:0:0:c1", connected()),
        ("authorization", "undo_authorization:0:c1", connected()),
    ];
    for (kind, name, payload) in &cases {
        for uri in [
            answer_uri(&exec, kind, name),
            answer_by_id_uri(SWS_WORKFLOW, "answer-2", kind, name),
        ] {
            let (status, body) = fixture.send(Call::new(&uri, payload.clone(), mutate)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
        }
    }
    assert_eq!(fixture.signals(exec_id).await, vec![], "no forged answer");
    assert!(
        fixture
            .rows(mutate.actor(), OP_WORKFLOW_AGENT_ANSWER)
            .await
            .is_empty(),
        "the scope layer refuses before the handler runs"
    );

    let mut expected = Vec::new();
    for (i, caller) in fixture.callers[1..].iter().enumerate() {
        for (kind, name, payload) in &cases {
            let name = format!("{name}-{i}");
            let uri = answer_uri(&exec, kind, &name);
            let (status, body) = fixture.send(Call::new(&uri, payload.clone(), caller)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{uri}: {body}");
            assert_eq!(body["signal_delivered"], json!(true), "{body}");
            expected.push(StoredSignal {
                name: name.clone(),
                payload: payload.clone(),
                key: None,
            });

            let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            let row = rows.first().expect("one row per answer");
            assert_eq!(row.status, STATUS_SUCCEEDED, "{row:?}");
            assert_eq!(row.actor, caller.actor());
            assert_eq!(row.target_id.as_deref(), Some(exec.as_str()));
            assert!(row.route_or_command.ends_with(&name), "{row:?}");
            assert!(
                row.route_or_command
                    .contains(&format!("/agent-answers/{kind}/")),
                "{row:?}"
            );
        }
        let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
        assert_eq!(rows.len(), cases.len(), "one row per request: {rows:?}");
    }
    assert_eq!(fixture.signals(exec_id).await, expected);
}

/// A demotion clear payload for the native tool `send`.
fn clear(violations: u32) -> Value {
    json!({
        "target": {"kind": "native", "tool": "send", "violations": violations},
        "cleared_by": "forged",
        "reason": "the tool was fixed",
    })
}

/// The demotion route (issue #3005) needs the answer grant, takes the
/// `tool_demotion:` names only and refuses an undecodable clear. It stamps
/// the audit actor as `cleared_by`, over the value that the client sent.
/// Each request writes one `workflow.agent_answer` row.
#[tokio::test]
async fn the_demotion_route_stamps_the_actor_and_needs_the_grant() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-5", "RUNNING").await;
    let exec = exec_id.to_string();
    let name = "tool_demotion:clear";
    let mutate = &fixture.callers[0];
    for uri in [
        answer_uri(&exec, "demotion", name),
        answer_by_id_uri(SWS_WORKFLOW, "answer-5", "demotion", name),
    ] {
        let (status, body) = fixture.send(Call::new(&uri, clear(1), mutate)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    }
    assert!(
        fixture
            .rows(mutate.actor(), OP_WORKFLOW_AGENT_ANSWER)
            .await
            .is_empty(),
        "the scope layer refuses before the handler runs"
    );

    let admin = &fixture.callers[1];
    let uri = answer_uri(&exec, "demotion", "tool_approval:0:0:c1");
    let (status, body) = fixture.send(Call::new(&uri, clear(1), admin)).await;
    assert_bad_answer(status, &body, ANSWER_KIND_MISMATCH, "demotion");
    let undecodable = [
        approve(),
        json!({}),
        json!({"target": {"kind": "all"}}),
        json!({"target": {"kind": "native", "tool": "send"}}),
    ];
    for payload in undecodable {
        let uri = answer_uri(&exec, "demotion", name);
        let (status, body) = fixture.send(Call::new(&uri, payload.clone(), admin)).await;
        assert_bad_answer(status, &body, UNDECODABLE_ANSWER, "demotion");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|m| m.contains("DemotionClear")),
            "{payload}: {body}"
        );
    }
    assert_eq!(fixture.signals(exec_id).await, vec![], "no signal lands");
    assert_eq!(
        fixture.failed_rows(admin.actor()).await.len(),
        5,
        "one failed row per refusal"
    );

    let mut expected = Vec::new();
    for caller in &fixture.callers[1..] {
        for uri in [
            answer_uri(&exec, "demotion", name),
            answer_by_id_uri(SWS_WORKFLOW, "answer-5", "demotion", name),
        ] {
            let before = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            let (status, body) = fixture.send(Call::new(&uri, clear(2), caller)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{uri}: {body}");
            assert_eq!(body["signal_delivered"], json!(true), "{body}");
            let mut payload = clear(2);
            payload["cleared_by"] = json!(caller.actor());
            expected.push(StoredSignal {
                name: name.to_string(),
                payload,
                key: None,
            });
            let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            assert_eq!(rows.len(), before.len() + 1, "one row per request");
            let row = rows.first().expect("one row per answer");
            assert_eq!(row.status, STATUS_SUCCEEDED, "{row:?}");
            assert!(
                row.route_or_command
                    .ends_with("/agent-answers/demotion/tool_demotion:clear"),
                "{row:?}"
            );
        }
    }
    assert_eq!(fixture.signals(exec_id).await, expected);
}

/// The by-id form resolves the business id, then delivers. It names the
/// resolved run in the body and the header. An unknown business id gets
/// `404` and one failed row.
#[tokio::test]
async fn the_by_id_answer_route_reaches_the_current_run() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-3", "RUNNING").await;
    let admin = &fixture.callers[1];

    // A percent-encoded name is decoded before the kind check.
    let uri = answer_by_id_uri(
        SWS_WORKFLOW,
        "answer-3",
        "approval",
        "tool_approval%3A0%3A0%3Ac1",
    );
    let edit = json!({"verdict": "edit", "arguments": {"text": "hello"}});
    let (status, body) = fixture.send(Call::new(&uri, edit.clone(), admin)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["execution_id"], json!(exec_id.to_string()), "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "{body}");
    assert_eq!(
        fixture.signals(exec_id).await,
        vec![StoredSignal {
            name: "tool_approval:0:0:c1".to_string(),
            payload: edit,
            key: None,
        }]
    );

    let before = fixture.failed_rows(admin.actor()).await.len();
    let uri = answer_by_id_uri(
        SWS_WORKFLOW,
        "no-such-run",
        "approval",
        "tool_approval:0:0:c1",
    );
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key("k-unresolved"))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let rows = fixture.failed_rows(admin.actor()).await;
    assert_eq!(rows.len(), before + 1, "{rows:?}");
    assert_eq!(rows[0].operation, OP_WORKFLOW_AGENT_ANSWER);
    assert!(rows[0].route_or_command.ends_with("tool_approval:0:0:c1"));
    // A failed resolution keeps the caller key, as every other answer row does.
    assert_eq!(rows[0].idempotency_key.as_deref(), Some("k-unresolved"));

    // The generic by-id signal route keeps the caller key the same way.
    let uri = format!("/workflows/by-id/{SWS_WORKFLOW}/no-such-run/signal/order_event");
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key("k-unresolved-signal"))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let rows = fixture.failed_rows(admin.actor()).await;
    assert_eq!(rows.len(), before + 2, "{rows:?}");
    assert_eq!(rows[0].operation, OP_WORKFLOW_SIGNAL);
    assert_eq!(
        rows[0].idempotency_key.as_deref(),
        Some("k-unresolved-signal")
    );
}

/// A keyed answer, then a keyed forge with the same caller key on each
/// generic route: each forge gets `403`, never the `202` replay. A retry of
/// the answer replays. A second answer with the same caller key lands,
/// because the stored key holds the signal name.
#[tokio::test]
async fn a_keyed_answer_is_never_replayed_to_a_forge() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-4", "RUNNING").await;
    let exec = exec_id.to_string();
    let admin = &fixture.callers[1];
    let name = "tool_approval:0:0:c1";
    let key = "k-answer";

    let uri = answer_uri(&exec, "approval", name);
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "{body}");
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(false), "the retry replays");

    let stored = agent_answer_idempotency_key(name, key);
    for caller in &fixture.callers {
        let uri = format!("/workflows/{exec}/signal/{name}");
        let (status, body) = fixture
            .send(Call::new(&uri, approve(), caller).key(key))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

        let uri = format!("/workflows/by-id/{SWS_WORKFLOW}/answer-4/signal/{name}");
        let (status, body) = fixture
            .send(Call::new(&uri, approve(), caller).key(key))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

        let uri = format!("/workflows/{SWS_WORKFLOW}/signal-with-start");
        let sws = json!({
            "workflow_id": "answer-4",
            "signal_name": name,
            "signal_payload": approve(),
            "idempotency_key": key,
        });
        let (status, body) = fixture.send(Call::new(&uri, sws, caller)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

        // The stored key itself is refused on the generic route.
        let uri = format!("/workflows/{exec}/signal/order_event");
        let (status, body) = fixture
            .send(Call::new(&uri, approve(), caller).key(&stored))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    let other = "tool_approval:0:1:c2";
    let uri = answer_uri(&exec, "approval", other);
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "no collision");

    assert_eq!(
        fixture.signals(exec_id).await,
        vec![
            StoredSignal {
                name: name.to_string(),
                payload: approve(),
                key: Some(stored),
            },
            StoredSignal {
                name: other.to_string(),
                payload: approve(),
                key: Some(agent_answer_idempotency_key(other, key)),
            },
        ]
    );
    // Each answer row records the caller key, as the SQLite rows do. So a
    // search by the key of a relay finds each answer.
    let rows = fixture.rows(admin.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    for row in &rows {
        assert_eq!(row.idempotency_key.as_deref(), Some(key), "{row:?}");
    }
}

/// An answer over the signal payload cap decodes, then fails at the cap. It
/// still writes one failed `workflow.agent_answer` row, as on SQLite.
#[tokio::test]
async fn an_answer_over_the_payload_cap_writes_one_failed_row() {
    let fixture = Fixture::new().await;
    let exec_id = fixture
        .seed_run(SWS_WORKFLOW, "answer-cap", "RUNNING")
        .await;
    let exec = exec_id.to_string();
    let admin = &fixture.callers[1];
    let name = "tool_approval:0:0:cap";
    let reason = "x".repeat(300 * 1024);
    let payload = json!({"verdict": "reject", "reason": reason});

    let uri = answer_uri(&exec, "approval", name);
    let (status, body) = fixture
        .send(Call::new(&uri, payload, admin).key("k-cap"))
        .await;
    assert!(status.is_client_error(), "{status}: {body}");
    assert_eq!(fixture.signals(exec_id).await, vec![], "nothing lands");

    let rows = fixture.rows(admin.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
    assert_eq!(rows.len(), 1, "one row per request: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.status, STATUS_FAILED, "{row:?}");
    assert_eq!(row.target_id.as_deref(), Some(exec.as_str()));
    assert_eq!(row.idempotency_key.as_deref(), Some("k-cap"));
    assert!(row.route_or_command.ends_with(name), "{row:?}");
    assert!(row.error_summary.is_some(), "{row:?}");
}

/// A session that holds `harvest-operator`, as host auth hands it over.
async fn attach_operator_session(mut request: Request, next: Next) -> axum::response::Response {
    if request.headers().contains_key("x-test-operator") {
        let mut data = HashMap::new();
        data.insert(
            autumn_harvest_plugin::roles::SESSION_ROLES_KEY.to_string(),
            autumn_harvest_plugin::roles::ROLE_OPERATOR.to_string(),
        );
        request
            .extensions_mut()
            .insert(Session::new_for_test("operator".to_string(), data));
    }
    next.run(request).await
}

/// The Vantage answer form needs the answer grant (issue #2972).
///
/// The API and Vantage share the token and role layers, as in the plugin
/// mount. A `mutate` token and a `harvest-operator` session each get `403`,
/// and no answer lands. An `admin` token delivers through the form.
#[tokio::test]
async fn the_vantage_answer_form_needs_the_answer_grant() {
    use autumn_harvest_plugin::roles::HarvestRoles;
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-ui", "RUNNING").await;
    let exec = exec_id.to_string();
    let state = &fixture.state;
    let combined =
        || harvest_api_router(state.clone()).nest("/ui", harvest_ui_router(state.clone()));
    let token_mount = StandaloneAdminAuth::new()
        .with_api_tokens()
        .mount(combined(), state);
    let role_mount = StandaloneAdminAuth::new()
        .with_roles(HarvestRoles::builtin())
        .mount(combined(), state)
        .layer(axum::middleware::from_fn(attach_operator_session));

    let post = |app: &axum::Router, kind: &str, name: &str, header: (&str, String)| {
        let body = super::vantage_walk::form_body(&[
            ("signal_name", name),
            ("payload", r#"{"verdict":"approve","outcome":"connected"}"#),
        ]);
        let request = Request::builder()
            .method("POST")
            .uri(format!("/ui/workflows/{exec}/agent-answers/{kind}"))
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin")
            .header(header.0, header.1)
            .body(Body::from(body))
            .expect("request");
        app.clone().oneshot(request)
    };

    let Caller::Token { secret: mutate, .. } = &fixture.callers[0] else {
        panic!("the first caller holds a mutate token");
    };
    let Caller::Token { secret: admin, .. } = &fixture.callers[1] else {
        panic!("the second caller holds an admin token");
    };
    let cases = [
        ("approval", "tool_approval:0:0:ui1"),
        ("authorization", "tool_authorization:0:0:0:ui1"),
    ];
    for (kind, name) in cases {
        let bearer = ("authorization", format!("Bearer {mutate}"));
        let response = post(&token_mount, kind, name, bearer)
            .await
            .expect("served");
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "mutate token {kind}"
        );

        let operator = ("x-test-operator", "1".to_string());
        let response = post(&role_mount, kind, name, operator)
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "operator {kind}");
    }
    assert_eq!(fixture.signals(exec_id).await, vec![], "no forged answer");

    let bearer = ("authorization", format!("Bearer {admin}"));
    let response = post(&token_mount, "approval", "tool_approval:0:0:ui2", bearer)
        .await
        .expect("served");
    assert!(
        response.status().is_redirection(),
        "an admin token delivers: {}",
        response.status()
    );
    assert_eq!(
        fixture.signals(exec_id).await,
        vec![StoredSignal {
            name: "tool_approval:0:0:ui2".to_string(),
            payload: approve(),
            key: None,
        }]
    );
}

/// A forger tries the stored key of an answer on a generic route and gets
/// `400`. A forger who sends an ordinary signal with the caller key first
/// gets `202`. Neither blocks the answer: it then lands with that key.
#[tokio::test]
async fn a_forged_key_never_blocks_an_answer() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-5", "RUNNING").await;
    let exec = exec_id.to_string();
    let forger = &fixture.callers[0];
    let admin = &fixture.callers[1];
    let name = "tool_approval:0:0:c1";
    let key = "k-claimed";
    let stored = agent_answer_idempotency_key(name, key);

    let uri = format!("/workflows/{exec}/signal/order_event");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), forger).key(&stored))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), forger).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "{body}");

    let uri = answer_uri(&exec, "approval", name);
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), admin).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "the answer lands");

    let signals = fixture.signals(exec_id).await;
    assert_eq!(signals.len(), 2, "{signals:?}");
    assert_eq!(signals[1].name, name);
    assert_eq!(signals[1].key.as_deref(), Some(stored.as_str()));
}

/// A model that answers from a fixed script.
#[derive(Debug)]
struct ScriptedModel {
    replies: Mutex<VecDeque<ChatResponse>>,
}

impl AgentModel for ScriptedModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let reply = self
            .replies
            .lock()
            .expect("the script lock")
            .pop_front()
            .ok_or_else(|| AgentError::new(ErrorKind::Provider, "the script ran out"));
        Box::pin(async move { reply })
    }
}

/// A running agent worker. Dropping it stops the worker.
pub struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.worker.shutdown();
        self.handle.abort();
    }
}

/// Start a worker of the agent workflows on `queue` and `default`.
pub fn run_agent_worker(pool: &DbPool, queue: &str, harness: AgentHarness) -> Running {
    let mut config = WorkerConfig::default()
        .with_queues([queue, "default"])
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 4;
    config.max_concurrent_activities = 4;
    let (registry, _dags, _schedules, config) = agents::register(HarvestBuilder::new(), harness)
        .worker(config)
        .build()
        .into_worker_parts();
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool.clone();
        async move { worker.run(&pool).await }
    });
    Running { worker, handle }
}

/// A gated agent call parks on its approval wait. A forge on the generic
/// route and an answer from a `mutate` token each get `403`, and the call
/// stays parked. A valid `Approve` on the answer route releases it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_valid_approve_on_the_answer_route_releases_the_parked_call() {
    let fixture = Fixture::new().await;
    let writes = Arc::new(Mutex::new(Vec::<Value>::new()));
    let tool = {
        let writes = Arc::clone(&writes);
        FnTool::new(
            "write",
            "A test write.",
            json!({"type": "object"}),
            move |input: Value| {
                let writes = Arc::clone(&writes);
                async move {
                    writes.lock().expect("the writes lock").push(input.clone());
                    Ok(json!({"saved": true}))
                }
            },
        )
        .effect(ToolEffect::Write)
        .shared()
    };
    let model = Arc::new(ScriptedModel {
        replies: Mutex::new(VecDeque::from([
            ChatResponse {
                content: vec![ContentPart::ToolCall {
                    id: "w1".to_string(),
                    name: "write".to_string(),
                    arguments: json!({"text": "hi"}),
                }],
                stop_reason: StopReason::ToolUse,
                usage: TokenUsage::new(3, 0),
            },
            ChatResponse {
                content: vec![ContentPart::Text("saved".to_string())],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::new(2, 0),
            },
        ])),
    });
    let harness = AgentHarness::new(model).tool(tool).policy(Arc::new(
        ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
    ));
    let queue = "answer-route-agent";
    let pg = PostgresAgents::single(fixture.pool.clone()).with_queue(queue);
    let _worker = run_agent_worker(&fixture.pool, queue, harness);

    let exec_id = agents::start(&pg, &AgentTask::new("Save a note."))
        .await
        .expect("the run starts");
    let RunState::WaitingSignal(signal) = agents::wait_run(&pg, exec_id, LIMIT)
        .await
        .expect("the run state")
    else {
        panic!("the run should wait for an approval");
    };
    assert!(signal.starts_with("tool_approval:"), "{signal}");
    let exec = exec_id.to_string();

    let forge = format!("/workflows/{exec}/signal/{signal}");
    let (status, body) = fixture
        .send(Call::new(&forge, approve(), &fixture.callers[1]))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let uri = answer_uri(&exec, "approval", &signal);
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), &fixture.callers[0]))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        agents::run_state(&pg, exec_id).await.expect("the state"),
        RunState::WaitingSignal(signal.clone()),
        "the call stays parked"
    );
    assert!(writes.lock().expect("the writes lock").is_empty());

    let (status, body) = fixture
        .send(Call::new(&uri, approve(), &fixture.callers[1]).key("approve-1"))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let RunState::Completed(_) = agents::wait_run(&pg, exec_id, LIMIT)
        .await
        .expect("the run state")
    else {
        panic!("the run should complete after the approval");
    };
    assert_eq!(
        *writes.lock().expect("the writes lock"),
        vec![json!({"text": "hi"})],
        "the released call ran once"
    );
}

/// A reconcile answer payload with a forged actor.
fn landed() -> Value {
    json!({"verdict": "landed", "answered_by": "forged"})
}

/// The reconcile route (issue #3029) needs the answer grant, takes the
/// `tool_reconcile:` names only and refuses an undecodable answer. It
/// stamps the audit actor as `answered_by`, over the value that the client
/// sent. Each request writes one `workflow.agent_answer` row.
#[tokio::test]
async fn the_reconcile_route_stamps_the_actor_and_needs_the_grant() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "answer-6", "RUNNING").await;
    let exec = exec_id.to_string();
    let name = "tool_reconcile:0:0:c1";
    let mutate = &fixture.callers[0];
    for uri in [
        answer_uri(&exec, "reconcile", name),
        answer_by_id_uri(SWS_WORKFLOW, "answer-6", "reconcile", name),
    ] {
        let (status, body) = fixture.send(Call::new(&uri, landed(), mutate)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    }
    assert!(
        fixture
            .rows(mutate.actor(), OP_WORKFLOW_AGENT_ANSWER)
            .await
            .is_empty(),
        "the scope layer refuses before the handler runs"
    );

    let admin = &fixture.callers[1];
    for wrong in ["tool_approval:0:0:c1", "tool_demotion:clear", "order_event"] {
        let uri = answer_uri(&exec, "reconcile", wrong);
        let (status, body) = fixture.send(Call::new(&uri, landed(), admin)).await;
        assert_bad_answer(status, &body, ANSWER_KIND_MISMATCH, "reconcile");
    }
    let undecodable = [
        approve(),
        json!({}),
        json!({"verdict": "maybe"}),
        json!({"verdict": "landed", "answered_by": 7}),
        json!("landed"),
    ];
    for payload in undecodable {
        let uri = answer_uri(&exec, "reconcile", name);
        let (status, body) = fixture.send(Call::new(&uri, payload.clone(), admin)).await;
        assert_bad_answer(status, &body, UNDECODABLE_ANSWER, "reconcile");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|m| m.contains("ReconcileAnswer")),
            "{payload}: {body}"
        );
    }
    assert_eq!(fixture.signals(exec_id).await, vec![], "no signal lands");
    assert_eq!(
        fixture.failed_rows(admin.actor()).await.len(),
        8,
        "one failed row per refusal"
    );

    let mut expected = Vec::new();
    for caller in &fixture.callers[1..] {
        for (verdict, uri) in [
            ("landed", answer_uri(&exec, "reconcile", name)),
            (
                "clear_all",
                answer_by_id_uri(SWS_WORKFLOW, "answer-6", "reconcile", name),
            ),
        ] {
            let before = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            let sent = json!({"verdict": verdict, "answered_by": "forged"});
            let (status, body) = fixture.send(Call::new(&uri, sent, caller)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{uri}: {body}");
            assert_eq!(body["signal_delivered"], json!(true), "{body}");
            expected.push(StoredSignal {
                name: name.to_string(),
                payload: json!({"verdict": verdict, "answered_by": caller.actor()}),
                key: None,
            });
            let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            assert_eq!(rows.len(), before.len() + 1, "one row per request");
            let row = rows.first().expect("one row per answer");
            assert_eq!(row.status, STATUS_SUCCEEDED, "{row:?}");
            assert!(
                row.route_or_command
                    .ends_with(&format!("/agent-answers/reconcile/{name}")),
                "{row:?}"
            );
        }
    }
    assert_eq!(fixture.signals(exec_id).await, expected);
}

/// Whether a list query of the running `agent_loop` runs by the search
/// attribute `agent_unknown_outcome` finds `exec` (issue #3026).
async fn pending(fixture: &Fixture, exec: ExecutionId) -> bool {
    let attrs = json!({ autumn_harvest_agent::UNKNOWN_OUTCOME_ATTR: true });
    let mut conn = fixture.conn().await;
    autumn_harvest::execution::list_running_with_search_attrs(
        &mut conn,
        "agent_loop",
        &attrs,
        None,
        500,
    )
    .await
    .expect("list the runs by the attribute")
    .iter()
    .any(|(found, _)| *found == exec)
}

/// The next approval wait of `exec` after the wait `previous`.
pub async fn next_wait(pg: &PostgresAgents, exec: ExecutionId, previous: Option<&str>) -> String {
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        match agents::wait_run(pg, exec, LIMIT).await.expect("the state") {
            RunState::WaitingSignal(signal) if Some(signal.as_str()) != previous => return signal,
            RunState::WaitingSignal(_) | RunState::Running => {}
            other => panic!("the run should wait for an approval: {other:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the next wait did not come in time"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The payloads that `exec` received on `signal`, oldest first.
pub async fn received(fixture: &Fixture, exec: ExecutionId, signal: &str) -> Vec<Value> {
    let mut conn = fixture.conn().await;
    autumn_harvest::store::load_history(&mut conn, exec)
        .await
        .expect("the history")
        .events
        .into_iter()
        .filter_map(|event| match event {
            autumn_harvest::event::WorkflowEvent::SignalReceived {
                signal_name,
                payload,
            } if signal_name == signal => Some(payload),
            _ => None,
        })
        .collect()
}

/// Approve the wait `signal` of `exec` on the approval route.
pub async fn approve_wait(fixture: &Fixture, exec: &str, signal: &str) {
    let uri = answer_uri(exec, "approval", signal);
    let (status, body) = fixture
        .send(Call::new(&uri, approve(), &fixture.callers[1]))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// A model reply that calls `send` once, as the call `id`.
fn send_call(id: &str) -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::ToolCall {
            id: id.to_string(),
            name: "send".to_string(),
            arguments: json!({"to": id}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::new(3, 0),
    }
}

/// An agent under an `Enforce` ceiling. Its model calls `send` four times,
/// and each call asks. The first run of `send` fails after it may have
/// acted. Each run counts in `sends`.
fn flaky_send_harness(sends: Arc<std::sync::atomic::AtomicUsize>) -> AgentHarness {
    let tool = FnTool::new(
        "send",
        "Send a message.",
        json!({"type": "object"}),
        move |_input: Value| {
            let run = sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if run == 0 {
                    Err(AgentError::new(ErrorKind::Tool, "the connection reset"))
                } else {
                    Ok(json!("sent"))
                }
            }
        },
    )
    .effect(ToolEffect::Write)
    .shared();
    let mut replies: VecDeque<ChatResponse> = ["s1", "s2", "s3", "s4"]
        .into_iter()
        .map(send_call)
        .collect();
    replies.push_back(ChatResponse {
        content: vec![ContentPart::Text("sent".to_string())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(2, 0),
    });
    let model = Arc::new(ScriptedModel {
        replies: Mutex::new(replies),
    });
    AgentHarness::new(model)
        .tool(tool)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
        ))
        .reversibility_ceiling(autumn_harvest_agent::RevMode::Enforce)
        .expect("phase 2 allows an Enforce ceiling")
}

/// Record section 9 of the phase 2 record, and hub section 5 criterion 3.
///
/// Under `Enforce`, a call with an unknown outcome leaves a pending entry.
/// A forged `tool_reconcile` `Landed` on the generic signal route and on
/// its by-id form each gets `403`. A `mutate` token gets `403` on the
/// answer route. The entry stays, so the next call of the tool still asks.
/// The same `Landed` on the `reconcile` route lifts the entry. Its
/// recorded payload names the actor in `answered_by`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_reconcile_answer_never_lifts_a_pending_entry() {
    let fixture = Fixture::new().await;
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let queue = "reconcile-route-agent";
    let pg = PostgresAgents::single(fixture.pool.clone()).with_queue(queue);
    let _worker = run_agent_worker(&fixture.pool, queue, flaky_send_harness(Arc::clone(&sends)));

    let mut task = AgentTask::new("Send it four times.");
    task.reversibility = Some(autumn_harvest_agent::RevMode::Enforce);
    let exec_id = agents::start(&pg, &task).await.expect("the run starts");
    let exec = exec_id.to_string();
    let admin = &fixture.callers[1];

    // The first send fails after it may have acted, so it is `Unknown`.
    let first = next_wait(&pg, exec_id, None).await;
    assert!(
        !pending(&fixture, exec_id).await,
        "no entry before the call"
    );
    approve_wait(&fixture, &exec, &first).await;
    let second = next_wait(&pg, exec_id, Some(&first)).await;
    assert!(pending(&fixture, exec_id).await, "the unknown call pends");

    // Each forge is refused, for each caller, and delivers nothing.
    let answer = "tool_reconcile:0:0:s1";
    let workflow_id = fixture.workflow_id(exec_id).await;
    for caller in &fixture.callers {
        for uri in [
            format!("/workflows/{exec}/signal/{answer}"),
            format!("/workflows/by-id/agent_loop/{workflow_id}/signal/{answer}"),
        ] {
            let (status, body) = fixture.send(Call::new(&uri, landed(), caller)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
            assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE, "{body}");
        }
    }
    let uri = answer_uri(&exec, "reconcile", answer);
    let (status, body) = fixture
        .send(Call::new(&uri, landed(), &fixture.callers[0]))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    approve_wait(&fixture, &exec, &second).await;

    // The entry stays: the next call still pends.
    let third = next_wait(&pg, exec_id, Some(&second)).await;
    assert!(pending(&fixture, exec_id).await, "a forge lifts nothing");
    let forged = received(&fixture, exec_id, answer).await;
    assert!(
        forged.is_empty(),
        "no forged answer is recorded: {forged:?}"
    );

    // The answer route lifts it at the next call of the tool.
    let (status, body) = fixture.send(Call::new(&uri, landed(), admin)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    approve_wait(&fixture, &exec, &third).await;
    let fourth = next_wait(&pg, exec_id, Some(&third)).await;
    assert!(!pending(&fixture, exec_id).await, "the answer lifts it");
    assert_eq!(
        received(&fixture, exec_id, answer).await,
        vec![json!({"verdict": "landed", "answered_by": admin.actor()})],
        "the recorded answer names the actor"
    );
    approve_wait(&fixture, &exec, &fourth).await;
    let RunState::Completed(_) = agents::wait_run(&pg, exec_id, LIMIT)
        .await
        .expect("the run state")
    else {
        panic!("the run should complete");
    };
    assert_eq!(
        sends.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "each approved send ran once"
    );
}
