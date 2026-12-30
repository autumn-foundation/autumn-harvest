//! `harvest dag publish` and the other stored DAG commands (issue #3269).
//!
//! A stored DAG is a JSON document that a running deploy runs with no new
//! build. These commands call the `/stored-dags` routes of the management
//! API. The writes need an admin token.
//!
//! | Command | Route |
//! |---|---|
//! | `check <file>` | `POST /stored-dags/check` |
//! | `publish <file>` | `POST /stored-dags` |
//! | `publish <file> --activate` | `GET /stored-dags`, then `POST /stored-dags` |
//! | `published` | `GET /stored-dags` |
//! | `versions <name>` | `GET /stored-dags/{name}` |
//! | `show <name> <hash>` | `GET /stored-dags/{name}/versions/{hash}` |
//! | `show <name>` | `GET /stored-dags/{name}`, then the `<hash>` route |
//! | `activations <name>` | `GET /stored-dags/{name}/activations` |
//! | `activate <name> <hash> --expected <h>` | `POST /stored-dags/{name}/activate` |
//! | `activate <name> <hash>` | `GET /stored-dags/{name}`, then the `activate` route |
//! | `rollback <name>` | `POST /stored-dags/{name}/rollback` |
//! | `run <name>` | `POST /workflows/harvest_stored_dag@{name}/start` |
//!
//! A document file is JSON or YAML. The command sends JSON.
//!
//! An activation is a compare-and-swap on the active version. Without
//! `--expected`, the command reads the active version first. A `409` then
//! says that another operator moved it in between.

use std::io::Read as _;
use std::path::{Path, PathBuf};

use clap::Args;
use serde_json::{Map, Value, json};

use crate::workflow_commands::DagCommand;
use crate::{ApiRequest, Cli, CliError, execute_request, path_segment};

/// The workflow type prefix of a run by name. It is
/// `autumn_harvest::workflow_table::STORED_DAG_TYPE_PREFIX`.
pub const STORED_DAG_TYPE_PREFIX: &str = "harvest_stored_dag@";

/// The arguments of `harvest dag publish`.
#[derive(Debug, Args)]
pub struct PublishArgs {
    /// The document: a JSON or YAML file, or `-` for stdin.
    pub file: PathBuf,
    /// Also make the published version the active one.
    #[arg(long)]
    pub activate: bool,
    /// The active hash that the activation expects, or `none` for a name
    /// with no active version. Without it, the command reads the active
    /// version first.
    #[arg(long, requires = "activate")]
    pub expected: Option<String>,
}

/// The arguments of `harvest dag activate`.
#[derive(Debug, Args)]
pub struct ActivateArgs {
    /// The stored DAG name.
    pub name: String,
    /// The version to activate: its content hash.
    pub hash: String,
    /// The active hash that the swap expects, or `none` for a name with no
    /// active version. Without it, the command reads the active version
    /// first.
    #[arg(long)]
    pub expected: Option<String>,
}

/// The arguments of `harvest dag run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// The stored DAG name. The run takes the active version.
    pub name: String,
    /// Inline JSON input of the run.
    #[arg(long, conflicts_with = "input_file")]
    pub input_json: Option<String>,
    /// A JSON file with the input of the run. Use `-` for stdin.
    #[arg(long, value_name = "PATH", conflicts_with = "input_json")]
    pub input_file: Option<PathBuf>,
    /// The workflow id of the run.
    #[arg(long)]
    pub workflow_id: Option<String>,
}

/// One stored DAG command. Each one maps to a `harvest dag` subcommand.
#[derive(Debug)]
pub enum StoredDagCommand<'a> {
    /// `check`.
    Check(&'a Path),
    /// `publish`.
    Publish(&'a PublishArgs),
    /// `published`.
    Published,
    /// `versions`.
    Versions(&'a str),
    /// `show`.
    Show(&'a str, Option<&'a str>),
    /// `activations`.
    Activations(&'a str),
    /// `activate`.
    Activate(&'a ActivateArgs),
    /// `rollback`.
    Rollback(&'a str),
    /// `run`.
    Run(&'a RunArgs),
}

impl<'a> StoredDagCommand<'a> {
    /// The stored DAG command of a `harvest dag` subcommand, or `None` for a
    /// compiled DAG command.
    #[must_use]
    pub fn of(command: &'a DagCommand) -> Option<Self> {
        Some(match command {
            DagCommand::Check { file } => Self::Check(file),
            DagCommand::Publish(args) => Self::Publish(args),
            DagCommand::Published => Self::Published,
            DagCommand::Versions { name } => Self::Versions(name),
            DagCommand::Show { name, hash } => Self::Show(name, hash.as_deref()),
            DagCommand::Activations { name } => Self::Activations(name),
            DagCommand::Activate(args) => Self::Activate(args),
            DagCommand::Rollback { name } => Self::Rollback(name),
            DagCommand::Run(args) => Self::Run(args),
            _ => return None,
        })
    }

    /// Whether the command reads the active version before its request.
    #[must_use]
    pub const fn reads_first(&self) -> bool {
        match self {
            Self::Publish(args) => args.activate && args.expected.is_none(),
            Self::Show(_, hash) => hash.is_none(),
            Self::Activate(args) => args.expected.is_none(),
            _ => false,
        }
    }
}

/// The base path of the routes of `name`.
fn base(name: &str) -> String {
    format!("/stored-dags/{}", path_segment(name))
}

/// An `--expected` value: a hash, or `none`.
fn expected(text: &str) -> Value {
    if text.trim().eq_ignore_ascii_case("none") {
        Value::Null
    } else {
        Value::String(text.trim().to_owned())
    }
}

/// Read the document at `path`, or stdin for `-`. JSON is read first. Any
/// other text is read as YAML.
///
/// # Errors
///
/// Returns [`CliError::InvalidInput`] when the file cannot be read, does not
/// parse, or is not one object.
pub fn read_document(path: &Path) -> Result<Value, CliError> {
    let text = if path == Path::new("-") {
        let mut text = String::new();
        std::io::stdin()
            .read_to_string(&mut text)
            .map_err(|e| CliError::InvalidInput(format!("cannot read stdin: {e}")))?;
        text
    } else {
        std::fs::read_to_string(path)
            .map_err(|e| CliError::InvalidInput(format!("cannot read {}: {e}", path.display())))?
    };
    parse_document(&text, path)
}

/// Parse a document text as JSON, else as YAML.
fn parse_document(text: &str, path: &Path) -> Result<Value, CliError> {
    let document = match serde_json::from_str::<Value>(text) {
        Ok(value) => value,
        Err(json_error) => serde_saphyr::from_str::<Value>(text).map_err(|yaml_error| {
            CliError::InvalidInput(format!(
                "{} is neither JSON ({json_error}) nor YAML ({yaml_error})",
                path.display()
            ))
        })?,
    };
    if document.is_object() {
        Ok(document)
    } else {
        Err(CliError::InvalidInput(format!(
            "{} must hold one stored DAG document, a JSON or YAML object",
            path.display()
        )))
    }
}

/// The `name` of a document.
fn document_name(document: &Value) -> Result<&str, CliError> {
    document
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| CliError::InvalidInput("the document has no \"name\"".to_owned()))
}

/// The publish request of `document`.
fn publish(document: Value, activate: Option<Value>) -> ApiRequest {
    let mut body = Map::new();
    body.insert("document".to_owned(), document);
    if let Some(expected) = activate {
        body.insert("activate".to_owned(), Value::Bool(true));
        body.insert("expected_active".to_owned(), expected);
    }
    ApiRequest::post("/stored-dags", Some(Value::Object(body)))
}

/// The activate request of `name`.
fn activate(name: &str, hash: &str, expected: Value) -> ApiRequest {
    let mut body = Map::new();
    body.insert("hash".to_owned(), Value::String(hash.to_owned()));
    body.insert("expected_active".to_owned(), expected);
    ApiRequest::post(
        format!("{}/activate", base(name)),
        Some(Value::Object(body)),
    )
}

/// The request of a one-request stored DAG command.
///
/// # Errors
///
/// Returns [`CliError::InvalidInput`] for a bad file or input, and
/// [`CliError::StoredDagIsMultiStep`] for a command that reads the active
/// version first.
pub fn request(command: &StoredDagCommand<'_>) -> Result<ApiRequest, CliError> {
    match command {
        StoredDagCommand::Check(file) => Ok(ApiRequest::post(
            "/stored-dags/check",
            Some(read_document(file)?),
        )),
        StoredDagCommand::Publish(args) => match (args.activate, &args.expected) {
            (false, _) => Ok(publish(read_document(&args.file)?, None)),
            (true, Some(want)) => Ok(publish(read_document(&args.file)?, Some(expected(want)))),
            (true, None) => Err(CliError::StoredDagIsMultiStep),
        },
        StoredDagCommand::Published => Ok(ApiRequest::get("/stored-dags")),
        StoredDagCommand::Versions(name) => Ok(ApiRequest::get(base(name))),
        StoredDagCommand::Show(name, Some(hash)) => Ok(ApiRequest::get(format!(
            "{}/versions/{}",
            base(name),
            path_segment(hash)
        ))),
        StoredDagCommand::Show(_, None) => Err(CliError::StoredDagIsMultiStep),
        StoredDagCommand::Activations(name) => {
            Ok(ApiRequest::get(format!("{}/activations", base(name))))
        }
        StoredDagCommand::Activate(args) => args.expected.as_deref().map_or_else(
            || Err(CliError::StoredDagIsMultiStep),
            |want| Ok(activate(&args.name, &args.hash, expected(want))),
        ),
        StoredDagCommand::Rollback(name) => Ok(ApiRequest::post(
            format!("{}/rollback", base(name)),
            Some(json!({})),
        )),
        StoredDagCommand::Run(args) => {
            let mut body = Map::new();
            let input = crate::parse_json_source(
                args.input_json.as_deref(),
                args.input_file.as_deref(),
                "run input",
            )?
            .unwrap_or_else(|| json!({}));
            body.insert("input".to_owned(), input);
            if let Some(id) = &args.workflow_id {
                body.insert("workflow_id".to_owned(), Value::String(id.clone()));
            }
            Ok(ApiRequest::post(
                format!(
                    "/workflows/{}/start",
                    path_segment(&format!("{STORED_DAG_TYPE_PREFIX}{}", args.name))
                ),
                Some(Value::Object(body)),
            ))
        }
    }
}

/// The active hash of a `versions` answer, or `null` for none.
fn active_of(versions: &Value) -> Result<Value, CliError> {
    match versions.get("active") {
        Some(Value::String(hash)) => Ok(Value::String(hash.clone())),
        Some(Value::Null) | None => Ok(Value::Null),
        Some(other) => Err(CliError::InvalidInput(format!(
            "the server answered an active version that is not a hash: {other}"
        ))),
    }
}

/// The active hash of `name` in a `published` answer, or `null` for none.
fn active_in(published: &Value, name: &str) -> Value {
    published
        .get("dags")
        .and_then(Value::as_array)
        .and_then(|dags| {
            dags.iter()
                .find(|dag| dag.get("name").and_then(Value::as_str) == Some(name))
        })
        .and_then(|dag| dag.get("hash"))
        .cloned()
        .unwrap_or(Value::Null)
}

/// Run a stored DAG command that reads the active version first.
///
/// # Errors
///
/// Returns the error of either request, or [`CliError::InvalidInput`] for a
/// bad file or answer.
pub async fn run_multi_step(cli: &Cli, command: &StoredDagCommand<'_>) -> Result<(), CliError> {
    let answer = match command {
        StoredDagCommand::Publish(args) => {
            let document = read_document(&args.file)?;
            let name = document_name(&document)?.to_owned();
            let published = execute_request(cli, &ApiRequest::get("/stored-dags")).await?;
            execute_request(cli, &publish(document, Some(active_in(&published, &name)))).await?
        }
        StoredDagCommand::Show(name, None) => {
            let versions = execute_request(cli, &ApiRequest::get(base(name))).await?;
            let Value::String(hash) = active_of(&versions)? else {
                return Err(CliError::InvalidInput(format!(
                    "stored DAG {name:?} has no active version: name one with `show {name} <hash>`"
                )));
            };
            let path = format!("{}/versions/{}", base(name), path_segment(&hash));
            execute_request(cli, &ApiRequest::get(path)).await?
        }
        StoredDagCommand::Activate(args) => {
            let versions = execute_request(cli, &ApiRequest::get(base(&args.name))).await?;
            let request = activate(&args.name, &args.hash, active_of(&versions)?);
            execute_request(cli, &request).await?
        }
        _ => execute_request(cli, &request(command)?).await?,
    };
    println!("{}", crate::format_output(&answer, cli.output)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ApiMethod;

    fn temp_file(name: &str, text: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("harvest-stored-dag-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join(name);
        std::fs::write(&path, text).expect("write the document");
        path
    }

    const YAML: &str = "name: sweep\nschema_version: 1\ndefault_queue: default\ntasks:\n  - id: sweep\n    activity: harvest_sql\n";

    #[test]
    fn a_yaml_document_is_sent_as_json() {
        let path = temp_file("sweep.yaml", YAML);
        let args = PublishArgs {
            file: path,
            activate: false,
            expected: None,
        };
        let request = request(&StoredDagCommand::Publish(&args)).expect("one request");
        assert_eq!(request.method, ApiMethod::Post);
        assert_eq!(request.path, "/stored-dags");
        let body = request.body.expect("a body");
        assert_eq!(body["document"]["name"], "sweep");
        assert_eq!(body["document"]["tasks"][0]["activity"], "harvest_sql");
        assert!(body.get("activate").is_none(), "{body}");
    }

    #[test]
    fn a_json_document_and_an_expected_hash_make_one_request() {
        let path = temp_file("sweep.json", r#"{"name":"sweep","tasks":[]}"#);
        let args = PublishArgs {
            file: path.clone(),
            activate: true,
            expected: Some("abc".to_owned()),
        };
        let body = request(&StoredDagCommand::Publish(&args))
            .expect("one request")
            .body
            .expect("a body");
        assert_eq!(body["activate"], true);
        assert_eq!(body["expected_active"], "abc");

        let none = PublishArgs {
            file: path,
            activate: true,
            expected: Some("NONE".to_owned()),
        };
        let body = request(&StoredDagCommand::Publish(&none))
            .expect("one request")
            .body
            .expect("a body");
        assert_eq!(body["expected_active"], Value::Null);
    }

    #[test]
    fn a_read_first_command_has_no_single_request() {
        let path = temp_file("multi.json", r#"{"name":"sweep"}"#);
        let publish = PublishArgs {
            file: path,
            activate: true,
            expected: None,
        };
        let activate = ActivateArgs {
            name: "sweep".to_owned(),
            hash: "abc".to_owned(),
            expected: None,
        };
        for command in [
            StoredDagCommand::Publish(&publish),
            StoredDagCommand::Activate(&activate),
            StoredDagCommand::Show("sweep", None),
        ] {
            assert!(
                matches!(request(&command), Err(CliError::StoredDagIsMultiStep)),
                "{command:?}"
            );
        }
    }

    #[test]
    fn each_command_maps_to_its_route() {
        let activate = ActivateArgs {
            name: "nightly/eu".to_owned(),
            hash: "abc".to_owned(),
            expected: Some("none".to_owned()),
        };
        let run = RunArgs {
            name: "nightly".to_owned(),
            input_json: Some(r#"{"day":"2026-12-30"}"#.to_owned()),
            input_file: None,
            workflow_id: Some("nightly-1".to_owned()),
        };
        let cases = [
            (StoredDagCommand::Published, ApiMethod::Get, "/stored-dags"),
            (
                StoredDagCommand::Versions("nightly/eu"),
                ApiMethod::Get,
                "/stored-dags/nightly%2Feu",
            ),
            (
                StoredDagCommand::Show("nightly", Some("abc")),
                ApiMethod::Get,
                "/stored-dags/nightly/versions/abc",
            ),
            (
                StoredDagCommand::Activations("nightly"),
                ApiMethod::Get,
                "/stored-dags/nightly/activations",
            ),
            (
                StoredDagCommand::Activate(&activate),
                ApiMethod::Post,
                "/stored-dags/nightly%2Feu/activate",
            ),
            (
                StoredDagCommand::Rollback("nightly"),
                ApiMethod::Post,
                "/stored-dags/nightly/rollback",
            ),
            (
                StoredDagCommand::Run(&run),
                ApiMethod::Post,
                "/workflows/harvest_stored_dag@nightly/start",
            ),
        ];
        for (command, method, path) in cases {
            let request = request(&command).expect("one request");
            assert_eq!(request.method, method, "{command:?}");
            assert_eq!(request.path, path, "{command:?}");
        }
        let body = request(&StoredDagCommand::Activate(&activate))
            .expect("one request")
            .body
            .expect("a body");
        assert_eq!(body, json!({ "hash": "abc", "expected_active": null }));
        let body = request(&StoredDagCommand::Run(&run))
            .expect("one request")
            .body
            .expect("a body");
        assert_eq!(
            body,
            json!({ "input": { "day": "2026-12-30" }, "workflow_id": "nightly-1" })
        );
    }

    #[test]
    fn a_document_must_be_one_object() {
        let list = temp_file("list.yaml", "- 1\n- 2\n");
        assert!(matches!(
            read_document(&list),
            Err(CliError::InvalidInput(message)) if message.contains("one stored DAG document")
        ));
        let broken = temp_file("broken.json", "{ name: [");
        assert!(matches!(
            read_document(&broken),
            Err(CliError::InvalidInput(_))
        ));
        assert!(matches!(
            document_name(&json!({ "tasks": [] })),
            Err(CliError::InvalidInput(_))
        ));
    }

    #[test]
    fn the_active_hash_is_read_from_each_answer() {
        let published = json!({ "dags": [
            { "name": "other", "hash": "o1" },
            { "name": "sweep", "hash": "s1" },
        ]});
        assert_eq!(active_in(&published, "sweep"), json!("s1"));
        assert_eq!(active_in(&published, "missing"), Value::Null);
        assert_eq!(
            active_of(&json!({ "active": "s1" })).expect("a hash"),
            json!("s1")
        );
        assert_eq!(
            active_of(&json!({ "active": null })).expect("none"),
            Value::Null
        );
        assert!(active_of(&json!({ "active": 3 })).is_err());
    }
}
