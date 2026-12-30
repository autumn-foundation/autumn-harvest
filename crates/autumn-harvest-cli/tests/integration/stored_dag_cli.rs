//! `harvest dag` stored DAG commands against a scripted server (issue #3269).

use super::agent_profile_cli::{body, first_line, scripted_server};
use autumn_harvest_cli::{Cli, CliError, run_cli};
use clap::Parser;
use serde_json::json;

const SWEEP_YAML: &str = "\
name: sweep
schema_version: 1
default_queue: default
tasks:
  - id: purge
    activity: harvest_sql
    with:
      target: main
      sql: DELETE FROM sessions WHERE expires_at < now()
";

fn document_file(text: &str) -> tempfile::TempPath {
    let file = tempfile::Builder::new()
        .suffix(".yaml")
        .tempfile()
        .expect("temp file");
    std::fs::write(file.path(), text).expect("write the document");
    file.into_temp_path()
}

fn cli(base_url: &str, args: &[&str]) -> Cli {
    let mut words = vec!["harvest", "--base-url", base_url, "dag"];
    words.extend_from_slice(args);
    Cli::try_parse_from(words).expect("parse")
}

/// `publish --activate` with no `--expected` reads the active hash of the
/// name, then publishes over it. The YAML file goes out as JSON.
#[tokio::test]
async fn publish_activate_reads_the_active_hash_then_publishes() {
    let path = document_file(SWEEP_YAML);
    let (base_url, task) = scripted_server(vec![
        (
            "200 OK",
            r#"{"dags":[{"name":"other","hash":"o1"},{"name":"sweep","hash":"s1"}]}"#.to_owned(),
        ),
        (
            "200 OK",
            r#"{"name":"sweep","hash":"s2","stored":true,"warnings":[]}"#.to_owned(),
        ),
    ])
    .await;
    let path_text = path.to_str().expect("a UTF-8 path");
    run_cli(cli(&base_url, &["publish", path_text, "--activate"]))
        .await
        .expect("publish");
    let requests = task.await.expect("server");
    assert_eq!(
        first_line(&requests[0]),
        "GET /api/harvest/stored-dags HTTP/1.1"
    );
    assert_eq!(
        first_line(&requests[1]),
        "POST /api/harvest/stored-dags HTTP/1.1"
    );
    let sent = body(&requests[1]);
    assert_eq!(sent["activate"], true);
    assert_eq!(sent["expected_active"], "s1");
    assert_eq!(sent["document"]["name"], "sweep");
    assert_eq!(sent["document"]["tasks"][0]["activity"], "harvest_sql");
}

/// A first publish of a name expects no active version.
#[tokio::test]
async fn a_first_publish_expects_no_active_version() {
    let path = document_file(SWEEP_YAML);
    let (base_url, task) = scripted_server(vec![
        ("200 OK", r#"{"dags":[]}"#.to_owned()),
        ("200 OK", r#"{"name":"sweep","hash":"s1"}"#.to_owned()),
    ])
    .await;
    let path_text = path.to_str().expect("a UTF-8 path");
    run_cli(cli(&base_url, &["publish", path_text, "--activate"]))
        .await
        .expect("publish");
    let requests = task.await.expect("server");
    assert_eq!(
        body(&requests[1])["expected_active"],
        serde_json::Value::Null
    );
}

/// `activate` with no `--expected` reads the versions of the name, then
/// swaps over the active hash.
#[tokio::test]
async fn activate_reads_the_active_hash_then_swaps() {
    let (base_url, task) = scripted_server(vec![
        (
            "200 OK",
            r#"{"name":"sweep","active":"s2","versions":[]}"#.to_owned(),
        ),
        (
            "200 OK",
            r#"{"name":"sweep","from":"s2","to":"s1"}"#.to_owned(),
        ),
    ])
    .await;
    run_cli(cli(&base_url, &["activate", "sweep", "s1"]))
        .await
        .expect("activate");
    let requests = task.await.expect("server");
    assert_eq!(
        first_line(&requests[0]),
        "GET /api/harvest/stored-dags/sweep HTTP/1.1"
    );
    assert_eq!(
        first_line(&requests[1]),
        "POST /api/harvest/stored-dags/sweep/activate HTTP/1.1"
    );
    assert_eq!(
        body(&requests[1]),
        json!({ "hash": "s1", "expected_active": "s2" })
    );
}

/// `show` with no hash reads the active hash, then the version.
#[tokio::test]
async fn show_without_a_hash_reads_the_active_version() {
    let (base_url, task) = scripted_server(vec![
        (
            "200 OK",
            r#"{"name":"sweep","active":"s2","versions":[]}"#.to_owned(),
        ),
        (
            "200 OK",
            r#"{"name":"sweep","hash":"s2","document":{}}"#.to_owned(),
        ),
    ])
    .await;
    run_cli(cli(&base_url, &["show", "sweep"]))
        .await
        .expect("show");
    let requests = task.await.expect("server");
    assert_eq!(
        first_line(&requests[1]),
        "GET /api/harvest/stored-dags/sweep/versions/s2 HTTP/1.1"
    );
}

/// `show` of a name with no active version fails before a second request.
#[tokio::test]
async fn show_of_a_name_with_no_active_version_fails() {
    let (base_url, task) = scripted_server(vec![(
        "200 OK",
        r#"{"name":"sweep","active":null,"versions":[]}"#.to_owned(),
    )])
    .await;
    let error = run_cli(cli(&base_url, &["show", "sweep"]))
        .await
        .expect_err("no active version");
    task.await.expect("server");
    assert!(
        matches!(error, CliError::InvalidInput(ref message) if message.contains("no active version")),
        "{error}"
    );
}

/// A stale `--expected` comes back as the 409 of the server.
#[tokio::test]
async fn a_stale_expected_hash_fails_with_the_conflict() {
    let message = r#"{"error":"the active version moved"}"#;
    let (base_url, task) = scripted_server(vec![("409 Conflict", message.to_owned())]).await;
    let error = run_cli(cli(
        &base_url,
        &["activate", "sweep", "s1", "--expected", "old"],
    ))
    .await
    .expect_err("a 409 fails");
    let requests = task.await.expect("server");
    assert_eq!(
        body(&requests[0]),
        json!({ "hash": "s1", "expected_active": "old" })
    );
    assert!(matches!(error, CliError::Http { status, .. } if status.as_u16() == 409));
}

/// `run` starts the workflow type of the name.
#[tokio::test]
async fn run_starts_the_stored_dag_workflow_type() {
    let (base_url, task) =
        scripted_server(vec![("200 OK", r#"{"execution_id":"e1"}"#.to_owned())]).await;
    run_cli(cli(
        &base_url,
        &["run", "sweep", "--input-json", r#"{"day":"2026-12-30"}"#],
    ))
    .await
    .expect("run");
    let requests = task.await.expect("server");
    assert_eq!(
        first_line(&requests[0]),
        "POST /api/harvest/workflows/harvest_stored_dag@sweep/start HTTP/1.1"
    );
    assert_eq!(
        body(&requests[0]),
        json!({ "input": { "day": "2026-12-30" } })
    );
}

/// `--expected` needs `--activate` on `publish`.
#[test]
fn publish_expected_needs_activate() {
    let parsed = Cli::try_parse_from([
        "harvest",
        "dag",
        "publish",
        "sweep.yaml",
        "--expected",
        "none",
    ]);
    assert!(parsed.is_err());
}
