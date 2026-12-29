use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use super::http::{
    self, HttpEndpoint, HttpFuture, HttpMethod, HttpRequest, HttpResponse, HttpTransport,
    OutboundRequest, TransportError,
};
use super::sql::{self, SqlFuture, SqlMode, SqlOutput, SqlRequest, SqlTarget};
use super::{BuiltinSteps, StepFailure};

fn sql_err(input: Value) -> StepFailure {
    SqlRequest::parse(input).expect_err("the input must fail")
}

#[test]
fn a_sql_input_parses_with_defaults() {
    let r = SqlRequest::parse(json!({"database": "w", "statement": " select 1 ;  "})).unwrap();
    assert_eq!(r.statement, "select 1");
    assert_eq!(r.mode, SqlMode::Query);
    assert_eq!(r.max_rows, sql::DEFAULT_MAX_ROWS);
    assert_eq!(r.params, Vec::<Value>::new());
}

#[test]
fn a_sql_input_breaking_a_rule_is_permanent() {
    for input in [
        json!({"database": "w", "statement": "  ; "}),
        json!({"database": "w", "statement": "x", "max_rows": 0}),
        json!({"database": "w", "statement": "x", "max_rows": sql::MAX_ROWS_LIMIT + 1}),
        json!({"database": "w", "statement": "x", "mode": "drop"}),
        json!({"database": "w", "statement": "x", "extra": 1}),
        json!({"database": "w", "statement": "x".repeat(sql::MAX_STATEMENT_BYTES + 1)}),
        json!({"database": "w", "statement": "x", "params": vec![1; sql::MAX_PARAMS + 1]}),
        json!({"statement": "x"}),
    ] {
        let e = sql_err(input);
        assert!(e.is_permanent());
        assert_eq!(e.error_type(), "InvalidSqlStep");
    }
}

#[test]
fn parameters_bind_as_text_or_null() {
    let r = SqlRequest::parse(json!({"database": "w", "statement": "x",
        "params": [null, "a", 2, 1.5, true, {"k": [1]}]}))
    .unwrap();
    assert_eq!(
        r.text_params(),
        vec![
            None,
            Some("a".into()),
            Some("2".into()),
            Some("1.5".into()),
            Some("true".into()),
            Some(r#"{"k":[1]}"#.into())
        ]
    );
}

#[derive(Default)]
struct FakeSql {
    writes: bool,
    seen: Mutex<Vec<SqlRequest>>,
}

impl SqlTarget for Arc<FakeSql> {
    fn allows_writes(&self) -> bool {
        self.writes
    }

    fn run<'a>(&'a self, request: &'a SqlRequest) -> SqlFuture<'a> {
        self.seen.lock().unwrap().push(request.clone());
        Box::pin(async {
            Ok(SqlOutput::Rows {
                rows: vec![json!({"n": 1})],
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn the_sql_step_names_a_database_of_the_worker() {
    let fake = Arc::new(FakeSql::default());
    let steps = BuiltinSteps::new().sql("w", fake.clone());
    let out = sql::run(&steps, json!({"database": "w", "statement": "select 1"}))
        .await
        .unwrap();
    assert_eq!(
        out,
        json!({"row_count": 1, "truncated": false, "rows": [{"n": 1}]})
    );
    assert_eq!(fake.seen.lock().unwrap().len(), 1);

    let e = sql::run(&steps, json!({"database": "x", "statement": "select 1"}))
        .await
        .unwrap_err();
    assert_eq!(e.error_type(), "UnknownDatabase");
    assert!(e.is_permanent());
}

#[tokio::test]
async fn execute_mode_needs_a_target_that_allows_writes() {
    let fake = Arc::new(FakeSql::default());
    let steps = BuiltinSteps::new().sql("w", fake.clone());
    let e = sql::run(
        &steps,
        json!({"database": "w", "statement": "delete from t", "mode": "execute"}),
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "WritesNotAllowed");
    assert!(e.is_permanent());
    assert!(
        fake.seen.lock().unwrap().is_empty(),
        "the target never saw the statement"
    );
}

#[test]
fn sql_output_has_a_fixed_shape() {
    assert_eq!(
        SqlOutput::Affected { rows_affected: 3 }.into_value(),
        json!({"rows_affected": 3})
    );
    assert_eq!(
        SqlOutput::Rows {
            rows: vec![],
            truncated: true
        }
        .into_value(),
        json!({"row_count": 0, "truncated": true, "rows": []})
    );
}

fn http_req(input: Value) -> Result<HttpRequest, StepFailure> {
    HttpRequest::parse(input)
}

#[test]
fn an_http_input_parses_with_defaults() {
    let r = http_req(json!({"endpoint": "e", "path": "/v1/carts",
        "query": {"limit": 10, "skip": null, "q": "a b"}, "headers": {"X-Trace": "1"}}))
    .unwrap();
    assert_eq!(r.method, HttpMethod::Get);
    assert_eq!(r.query.get("limit").map(String::as_str), Some("10"));
    assert!(
        !r.query.contains_key("skip"),
        "a null query value is left out"
    );
    assert_eq!(r.headers.get("x-trace").map(String::as_str), Some("1"));
    assert!(r.can_resend());
}

#[test]
fn paths_that_leave_the_base_are_refused() {
    for path in [
        "v1",
        "//evil.example/x",
        "/a/../b",
        "/a/%2e%2E/b",
        "/a/./b",
        "/a%2fb",
        "/a?x=1",
        "/a#f",
        "/a\\b",
        "/a b",
        "/a\nb",
        "",
    ] {
        let e = http_req(json!({"endpoint": "e", "path": path})).expect_err(path);
        assert_eq!(e.error_type(), "InvalidHttpStep", "{path}");
        assert!(e.is_permanent());
    }
    let long = format!("/{}", "a".repeat(http::MAX_PATH_BYTES));
    assert!(http_req(json!({"endpoint": "e", "path": long})).is_err());
}

#[test]
fn a_step_cannot_set_a_credential_or_framing_header() {
    for name in [
        "Authorization",
        "cookie",
        "host",
        "content-length",
        "transfer-encoding",
        "proxy-authorization",
        "connection",
        "bad name",
        "",
    ] {
        let e = http_req(json!({"endpoint": "e", "path": "/", "headers": {name: "v"}}))
            .expect_err(name);
        assert!(e.is_permanent(), "{name}");
    }
    assert!(
        http_req(json!({"endpoint": "e", "path": "/", "headers": {"x": "a\r\nb: c"}})).is_err()
    );
}

#[test]
fn a_get_has_no_body_and_ok_status_is_a_status() {
    assert!(http_req(json!({"endpoint": "e", "path": "/", "body": {"a": 1}})).is_err());
    assert!(
        http_req(json!({"endpoint": "e", "path": "/", "method": "HEAD", "body": null})).is_err()
    );
    assert!(http_req(json!({"endpoint": "e", "path": "/", "ok_status": [700]})).is_err());
    assert!(http_req(json!({"endpoint": "e", "path": "/", "method": "TRACE"})).is_err());
}

#[derive(Default)]
struct FakeHttp {
    replies: Mutex<Vec<Result<HttpResponse, TransportError>>>,
    seen: Mutex<Vec<OutboundRequest>>,
}

impl HttpTransport for Arc<FakeHttp> {
    fn send(&self, request: OutboundRequest) -> HttpFuture {
        self.seen.lock().unwrap().push(request);
        let reply = self.replies.lock().unwrap().remove(0);
        Box::pin(async move { reply })
    }
}

fn response(status: u16, headers: &[(&str, &str)], body: &[u8]) -> HttpResponse {
    HttpResponse {
        status,
        headers: headers
            .iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
            .collect(),
        body: body.to_vec(),
    }
}

fn endpoint(fake: &Arc<FakeHttp>) -> HttpEndpoint {
    HttpEndpoint::new("https://api.example/base/", fake.clone())
        .unwrap()
        .header("Authorization", "Bearer secret")
        .unwrap()
        .methods(&[HttpMethod::Get, HttpMethod::Post])
        .timeout(Duration::from_secs(5))
}

#[tokio::test]
async fn the_http_step_joins_the_base_and_sends_endpoint_headers_first() {
    let fake = Arc::new(FakeHttp::default());
    fake.replies.lock().unwrap().push(Ok(response(
        200,
        &[
            ("content-type", "application/json; charset=utf-8"),
            ("set-cookie", "s=1"),
            ("x-id", "7"),
        ],
        br#"{"ok":true}"#,
    )));
    let steps = BuiltinSteps::new().http("api", endpoint(&fake));
    let out = http::run(
        &steps,
        json!({"endpoint": "api", "method": "POST", "path": "/v1/sweep",
        "query": {"dry": true}, "headers": {"x-trace": "t"}, "body": {"n": 1}}),
    )
    .await
    .unwrap();
    assert_eq!(
        out,
        json!({"status": 200, "headers": {"content-type": "application/json; charset=utf-8", "x-id": "7"}, "body": {"ok": true}})
    );
    let sent = fake.seen.lock().unwrap()[0].clone();
    assert_eq!(
        sent.url.as_str(),
        "https://api.example/base/v1/sweep?dry=true"
    );
    assert_eq!(
        sent.headers[0],
        ("authorization".to_owned(), "Bearer secret".to_owned())
    );
    assert!(
        sent.headers
            .contains(&("content-type".to_owned(), "application/json".to_owned()))
    );
    assert_eq!(sent.body.as_deref(), Some(br#"{"n":1}"#.as_slice()));
    assert_eq!(sent.timeout, Duration::from_secs(5));
    assert!(
        !format!("{sent:?}").contains("secret"),
        "Debug hides header values"
    );
    assert!(!format!("{steps:?}").contains("secret"));
}

#[tokio::test]
async fn the_endpoint_limits_methods_and_its_headers_win() {
    let fake = Arc::new(FakeHttp::default());
    let steps = BuiltinSteps::new().http("api", endpoint(&fake));
    let e = http::run(
        &steps,
        json!({"endpoint": "api", "method": "DELETE", "path": "/x"}),
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "MethodNotAllowed");
    let e = http::run(&steps, json!({"endpoint": "nope", "path": "/x"}))
        .await
        .unwrap_err();
    assert_eq!(e.error_type(), "UnknownEndpoint");
    let ep = HttpEndpoint::new("https://api.example", fake.clone())
        .unwrap()
        .header("x-key", "k")
        .unwrap();
    let steps = BuiltinSteps::new().http("api", ep);
    let e = http::run(
        &steps,
        json!({"endpoint": "api", "path": "/x", "headers": {"X-Key": "mine"}}),
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "InvalidHttpStep");
    assert!(fake.seen.lock().unwrap().is_empty());
}

#[test]
fn an_endpoint_base_must_be_plain_http() {
    let fake = Arc::new(FakeHttp::default());
    for base in [
        "ftp://x",
        "https://u@x",
        "https://x/?q=1",
        "https://x/#f",
        "not a url",
    ] {
        assert!(HttpEndpoint::new(base, fake.clone()).is_err(), "{base}");
    }
    assert!(
        HttpEndpoint::new("https://x", fake)
            .unwrap()
            .header("a\nb", "v")
            .is_err()
    );
}

async fn outcome(
    method: &str,
    idempotent: bool,
    reply: Result<HttpResponse, TransportError>,
) -> Result<Value, StepFailure> {
    let fake = Arc::new(FakeHttp::default());
    fake.replies.lock().unwrap().push(reply);
    let ep = endpoint(&fake).methods(&[HttpMethod::Get, HttpMethod::Post, HttpMethod::Put]);
    let steps = BuiltinSteps::new().http("api", ep);
    let mut input =
        json!({"endpoint": "api", "method": method, "path": "/x", "idempotent": idempotent});
    if method != "GET" {
        input["body"] = json!({});
    }
    http::run(&steps, input).await
}

/// Method, `idempotent` flag, reply, whether it retries, error type.
type Case = (
    &'static str,
    bool,
    Result<HttpResponse, TransportError>,
    bool,
    &'static str,
);

#[tokio::test]
async fn a_post_never_retries_when_its_outcome_is_unknown() {
    // (method, idempotent flag, reply, retryable?, error type)
    let lost = || Err(TransportError::Lost("reset".into()));
    let not_sent = || Err(TransportError::NotSent("refused".into()));
    let cases: Vec<Case> = vec![
        ("GET", false, lost(), true, "HttpLost"),
        ("PUT", false, lost(), true, "HttpLost"),
        ("POST", false, lost(), false, "HttpOutcomeUnknown"),
        ("POST", true, lost(), true, "HttpLost"),
        ("POST", false, not_sent(), true, "HttpNotSent"),
        (
            "GET",
            false,
            Ok(response(503, &[], b"")),
            true,
            "HttpStatus",
        ),
        (
            "POST",
            false,
            Ok(response(503, &[], b"")),
            false,
            "HttpOutcomeUnknown",
        ),
        (
            "POST",
            true,
            Ok(response(500, &[], b"")),
            true,
            "HttpStatus",
        ),
        (
            "POST",
            false,
            Ok(response(429, &[], b"")),
            true,
            "HttpStatus",
        ),
        (
            "POST",
            false,
            Ok(response(408, &[], b"")),
            true,
            "HttpStatus",
        ),
        (
            "GET",
            false,
            Ok(response(404, &[], b"")),
            false,
            "HttpStatus",
        ),
        (
            "POST",
            false,
            Err(TransportError::TooLarge),
            false,
            "HttpResponseTooLarge",
        ),
    ];
    for (method, idem, reply, retryable, kind) in cases {
        let e = outcome(method, idem, reply).await.expect_err("must fail");
        assert_eq!(e.is_permanent(), !retryable, "{method} {idem} {kind}");
        assert_eq!(e.error_type(), kind, "{method} {idem}");
    }
}

#[tokio::test]
async fn retry_after_is_passed_on_and_capped() {
    let e = outcome(
        "GET",
        false,
        Ok(response(429, &[("retry-after", "7")], b"")),
    )
    .await
    .unwrap_err();
    assert_eq!(e.retry_after(), Some(Duration::from_secs(7)));
    let e = outcome(
        "GET",
        false,
        Ok(response(503, &[("retry-after", "999999")], b"")),
    )
    .await
    .unwrap_err();
    assert_eq!(e.retry_after(), Some(http::MAX_RETRY_AFTER));
    let e = outcome(
        "GET",
        false,
        Ok(response(503, &[("retry-after", "soon")], b"")),
    )
    .await
    .unwrap_err();
    assert_eq!(e.retry_after(), None);
}

#[tokio::test]
async fn ok_status_and_text_bodies() {
    let fake = Arc::new(FakeHttp::default());
    fake.replies.lock().unwrap().push(Ok(response(
        404,
        &[("content-type", "text/plain")],
        b"gone",
    )));
    fake.replies
        .lock()
        .unwrap()
        .push(Ok(response(204, &[], b"")));
    let steps = BuiltinSteps::new().http("api", endpoint(&fake));
    let out = http::run(
        &steps,
        json!({"endpoint": "api", "path": "/x", "ok_status": [404]}),
    )
    .await
    .unwrap();
    assert_eq!(out["status"], 404);
    assert_eq!(out["body"], "gone");
    let out = http::run(&steps, json!({"endpoint": "api", "path": "/x"}))
        .await
        .unwrap();
    assert_eq!(out["body"], Value::Null);
}

#[test]
fn the_activities_are_the_two_steps() {
    let names: Vec<_> = super::activities().iter().map(|a| a.name).collect();
    assert_eq!(names, [super::SQL_ACTIVITY, super::HTTP_ACTIVITY]);
    assert!(
        super::activities()
            .iter()
            .all(|a| !a.is_local && a.max_input_bytes.is_some())
    );
}

#[test]
fn a_step_failure_is_a_typed_payload() {
    let payload = StepFailure::permanent("UnknownDatabase", "no").into_payload();
    let parsed = crate::failure::parse_typed_payload(&payload).unwrap();
    assert!(parsed.non_retryable);
    assert_eq!(parsed.error_type, "UnknownDatabase");
}

#[test]
fn the_step_budget_keeps_a_reserve_before_the_attempt_deadline() {
    assert_eq!(super::step_budget(None).unwrap(), None);
    assert_eq!(
        super::step_budget(Some(Duration::from_secs(60))).unwrap(),
        Some(Duration::from_secs(58))
    );
    let e = super::step_budget(Some(super::DEADLINE_RESERVE)).unwrap_err();
    assert_eq!(e.error_type(), "StepNoTime");
    assert!(!e.is_permanent(), "nothing went out, so it can retry");
    assert_eq!(
        super::bounded(Duration::from_secs(30), Some(Duration::from_secs(5))),
        Duration::from_secs(5)
    );
    assert_eq!(
        super::bounded(Duration::from_secs(30), None),
        Duration::from_secs(30)
    );
}

/// A transport that never answers.
struct Silent;

impl HttpTransport for Silent {
    fn send(&self, _request: OutboundRequest) -> HttpFuture {
        Box::pin(std::future::pending())
    }
}

#[tokio::test(start_paused = true)]
async fn a_post_past_the_budget_is_permanent_and_a_get_retries() {
    let ep = HttpEndpoint::new("https://api.example", Silent)
        .unwrap()
        .methods(&[HttpMethod::Get, HttpMethod::Post])
        .timeout(Duration::from_secs(600));
    let steps = BuiltinSteps::new().http("api", ep);
    let budget = Some(Duration::from_secs(3));
    let e = http::run_within(
        &steps,
        json!({"endpoint": "api", "method": "POST", "path": "/x", "body": {}}),
        budget,
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "HttpOutcomeUnknown");
    assert!(e.is_permanent());
    let e = http::run_within(&steps, json!({"endpoint": "api", "path": "/x"}), budget)
        .await
        .unwrap_err();
    assert_eq!(e.error_type(), "HttpLost");
    assert!(!e.is_permanent());
}

#[tokio::test]
async fn the_budget_bounds_the_transport_timeout() {
    let fake = Arc::new(FakeHttp::default());
    fake.replies
        .lock()
        .unwrap()
        .push(Ok(response(200, &[], b"")));
    let steps = BuiltinSteps::new().http("api", endpoint(&fake));
    http::run_within(
        &steps,
        json!({"endpoint": "api", "path": "/x"}),
        Some(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    assert_eq!(fake.seen.lock().unwrap()[0].timeout, Duration::from_secs(2));
}

/// A SQL target that never answers, and records the budget it got.
#[derive(Default)]
struct SlowSql {
    budgets: Mutex<Vec<Option<Duration>>>,
}

impl SqlTarget for Arc<SlowSql> {
    fn allows_writes(&self) -> bool {
        true
    }

    fn run<'a>(&'a self, request: &'a SqlRequest) -> SqlFuture<'a> {
        self.budgets.lock().unwrap().push(request.budget);
        Box::pin(std::future::pending())
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_past_the_budget_is_permanent_and_a_query_retries() {
    let slow = Arc::new(SlowSql::default());
    let steps = BuiltinSteps::new().sql("w", slow.clone());
    let budget = Some(Duration::from_secs(3));
    let e = sql::run_within(
        &steps,
        json!({"database": "w", "mode": "execute", "statement": "delete from t"}),
        budget,
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "SqlOutcomeUnknown");
    assert!(e.is_permanent());
    assert_eq!(
        *slow.budgets.lock().unwrap(),
        [budget],
        "the target sees the budget"
    );
    let e = sql::run_within(
        &steps,
        json!({"database": "w", "statement": "select 1"}),
        budget,
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "SqlTimeout");
    assert!(!e.is_permanent());
}
