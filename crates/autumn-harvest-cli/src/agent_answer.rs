//! `harvest agents answer`: answer an agent wait on the answer route of its
//! kind (issue #2972).
//!
//! An agent wait parks on a signal under a reserved prefix, such as
//! `tool_approval:`. The generic signal route refuses such a name with `403`
//! and the error code `reserved_signal_namespace`. So the CLI sends the
//! answer to the route of its kind:
//!
//! | Form | Route |
//! |---|---|
//! | `harvest agents answer <exec> <kind> <signal_name>` | `POST /workflows/{id}/agent-answers/{kind}/{signal_name}` |
//! | `harvest agents answer --by-id <workflow_name> <workflow_id> <kind> <signal_name>` | `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/{kind}/{signal_name}` |
//!
//! The kind is a literal route segment. The server checks that the name
//! has a prefix of the kind and that the payload decodes as its answer
//! type. The CLI keeps only the route strings and the error code. The
//! engine crate holds the route templates, and a test compares the two.
//!
//! `harvest workflow signal` keeps the generic route. When the route
//! refuses a reserved name, [`reserved_signal_refusal`] turns the `403` into
//! an error that names this command.

use serde_json::Value;

use crate::{ApiRequest, CliError, parse_json_source, path_segment, query_encode};

/// The error code of the `403` that a generic signal route gives a reserved
/// name. It is `autumn_harvest_plugin::api::RESERVED_SIGNAL_NAMESPACE`.
pub const RESERVED_SIGNAL_NAMESPACE: &str = "reserved_signal_namespace";

/// The kinds of the answer routes: each kind is a literal route segment.
/// They are the route segments of `autumn_harvest_agent::AnswerKind`.
pub const ANSWER_KINDS: [&str; 5] = ["approval", "authorization", "demotion", "reconcile", "undo"];

/// The arguments of `harvest agents answer`.
#[derive(Debug, clap::Args)]
pub struct AnswerArgs {
    /// `<EXEC> <KIND> <SIGNAL_NAME>`, or `<KIND> <SIGNAL_NAME>` with
    /// `--by-id`. The kind is `approval`, `authorization`, `demotion`,
    /// `reconcile` or `undo`. The signal name is the name of the wait, such
    /// as `tool_approval:3:0:call_1`. For a pending call it is a name such
    /// as `tool_reconcile:3:0:call_1`. For a call to undo it is a name such
    /// as `tool_undo:3:0:call_1`. `harvest agents demotion clear` builds a
    /// checked demotion clear for you.
    #[arg(
        value_names = ["EXEC", "KIND", "SIGNAL_NAME"],
        num_args = 2..=3,
        required = true
    )]
    pub target: Vec<String>,
    /// Name the run by its workflow name and business id, such as
    /// `--by-id agent support/ada`. The execution id of a durable agent
    /// changes at continue-as-new, and the business id does not.
    #[arg(long, num_args = 2, value_names = ["WORKFLOW_NAME", "WORKFLOW_ID"])]
    pub by_id: Option<Vec<String>>,
    /// The answer as inline JSON, such as `{"verdict":"approve"}`,
    /// `{"outcome":"connected"}`, `{"verdict":"landed"}` or `{}`. The
    /// reconcile route records the caller as `answered_by`, and the undo
    /// route records it as `requested_by`.
    #[arg(long, conflicts_with = "payload_file")]
    pub payload_json: Option<String>,
    /// A file that holds the answer as JSON. Use `-` for stdin.
    #[arg(long, value_name = "PATH", conflicts_with = "payload_json")]
    pub payload_file: Option<std::path::PathBuf>,
    /// An exactly-once delivery key. The route stores it under
    /// `agent_answer:`, so no generic signal route can claim it first. A
    /// retry with the same key lands one answer.
    #[arg(long, value_name = "KEY", value_parser = crate::paths::parse_idempotency_key)]
    pub idempotency_key: Option<String>,
}

/// The run that an answer names.
enum Run<'a> {
    Execution(&'a str),
    BusinessId {
        workflow_name: &'a str,
        workflow_id: &'a str,
    },
}

/// The route path of one answer, with each segment percent-encoded.
#[must_use]
fn answer_path(run: &Run<'_>, kind: &str, signal_name: &str) -> String {
    let base = match run {
        Run::Execution(id) => format!("/workflows/{}", path_segment(id)),
        Run::BusinessId {
            workflow_name,
            workflow_id,
        } => format!(
            "/workflows/by-id/{}/{}",
            path_segment(workflow_name),
            path_segment(workflow_id)
        ),
    };
    format!(
        "{base}/agent-answers/{}/{}",
        path_segment(kind),
        path_segment(signal_name)
    )
}

/// The request of `harvest agents answer`.
///
/// # Errors
///
/// Returns an error for a wrong count of positional arguments, an unknown
/// kind, a missing payload or a payload that is not JSON.
pub fn answer_request(args: &AnswerArgs) -> Result<ApiRequest, CliError> {
    let (run, kind, signal_name) = match (args.by_id.as_deref(), args.target.as_slice()) {
        (Some([workflow_name, workflow_id]), [kind, signal_name]) => (
            Run::BusinessId {
                workflow_name,
                workflow_id,
            },
            kind,
            signal_name,
        ),
        (None, [exec, kind, signal_name]) => (Run::Execution(exec), kind, signal_name),
        (Some(_), _) => {
            return Err(CliError::InvalidInput(
                "with --by-id, give only <KIND> <SIGNAL_NAME>".to_owned(),
            ));
        }
        (None, _) => {
            return Err(CliError::InvalidInput(
                "give <EXEC> <KIND> <SIGNAL_NAME>, or --by-id <WORKFLOW_NAME> <WORKFLOW_ID> \
                 <KIND> <SIGNAL_NAME>"
                    .to_owned(),
            ));
        }
    };
    if !ANSWER_KINDS.contains(&kind.as_str()) {
        return Err(CliError::InvalidInput(format!(
            "unknown answer kind '{kind}'; use one of: {}",
            ANSWER_KINDS.join(", ")
        )));
    }
    let payload = parse_json_source(
        args.payload_json.as_deref(),
        args.payload_file.as_deref(),
        "answer payload",
    )?
    .ok_or_else(|| {
        CliError::InvalidInput("give the answer with --payload-json or --payload-file".to_owned())
    })?;
    // The key rides the query parameter, as on `workflow signal`. The body
    // stays the answer itself.
    let suffix = args
        .idempotency_key
        .as_deref()
        .map(|key| format!("?idempotency_key={}", query_encode(key)))
        .unwrap_or_default();
    Ok(ApiRequest::post(
        format!("{}{suffix}", answer_path(&run, kind, signal_name)),
        Some(payload),
    ))
}

/// The error of a `403` that refused a reserved signal name on the generic
/// signal route, or `None` for any other error.
///
/// The error keeps the message of the server, which names the answer
/// route. It adds the `harvest agents answer` command of the kind.
#[must_use]
pub fn reserved_signal_refusal(
    execution_id: &str,
    signal_name: &str,
    error: &CliError,
) -> Option<CliError> {
    let CliError::Http { status, body } = error else {
        return None;
    };
    if status.as_u16() != 403 {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    if body.get("error_code").and_then(Value::as_str) != Some(RESERVED_SIGNAL_NAMESPACE) {
        return None;
    }
    let message = body
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("the signal name is reserved")
        .to_owned();
    let hint = body
        .get("answer_kind")
        .and_then(Value::as_str)
        .filter(|kind| ANSWER_KINDS.contains(kind))
        .map_or_else(
            || "no `harvest agents answer` kind accepts this name".to_owned(),
            |kind| {
                format!(
                    "answer the wait with `harvest agents answer {execution_id} {kind} \
                     {signal_name} --payload-json <answer>`"
                )
            },
        );
    Some(CliError::ReservedSignalName { message, hint })
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::audit::AGENT_ANSWER_ROUTES;

    fn args(target: &[&str], by_id: Option<[&str; 2]>) -> AnswerArgs {
        AnswerArgs {
            target: target.iter().map(|s| (*s).to_owned()).collect(),
            by_id: by_id.map(|pair| pair.iter().map(|s| (*s).to_owned()).collect()),
            payload_json: Some(r#"{"verdict":"approve"}"#.to_owned()),
            payload_file: None,
            idempotency_key: None,
        }
    }

    /// Each CLI route is a route of the engine's answer route list, and
    /// each route of that list has a CLI form.
    #[test]
    fn each_cli_answer_route_is_an_engine_answer_route() {
        let mut built = Vec::new();
        for kind in ANSWER_KINDS {
            let by_exec = Run::Execution("{id}");
            let by_id = Run::BusinessId {
                workflow_name: "{workflow_name}",
                workflow_id: "{workflow_id}",
            };
            for run in [by_exec, by_id] {
                let path = answer_path(&run, kind, "{signal_name}")
                    .replace("%7B", "{")
                    .replace("%7D", "}");
                built.push(format!("POST {path}"));
            }
        }
        built.sort();
        let mut engine: Vec<String> = AGENT_ANSWER_ROUTES
            .iter()
            .map(|route| (*route).to_owned())
            .collect();
        engine.sort();
        assert_eq!(built, engine);
    }

    #[test]
    fn an_answer_posts_to_the_route_of_its_kind() {
        let request = answer_request(&args(&["e-1", "approval", "tool_approval:0:0:c1"], None))
            .expect("a request");
        assert_eq!(
            request.path,
            "/workflows/e-1/agent-answers/approval/tool_approval:0:0:c1"
        );
        let request = answer_request(&args(
            &["authorization", "undo_authorization:x"],
            Some(["agent", "support/ada"]),
        ))
        .expect("a request");
        assert_eq!(
            request.path,
            "/workflows/by-id/agent/support%2Fada/agent-answers/authorization/undo_authorization:x"
        );
        let request = answer_request(&args(
            &["undo", "tool_undo:1:0:c1"],
            Some(["agent", "support/ada"]),
        ))
        .expect("a request");
        assert_eq!(
            request.path,
            "/workflows/by-id/agent/support%2Fada/agent-answers/undo/tool_undo:1:0:c1"
        );
    }

    #[test]
    fn a_wrong_target_or_kind_is_refused_before_any_request() {
        for (target, by_id) in [
            (vec!["e-1", "approval"], None),
            (
                vec!["e-1", "approval", "tool_approval:x"],
                Some(["agent", "a/b"]),
            ),
            (vec!["e-1", "undo_request", "undo_request:tree"], None),
            (vec!["e-1", "Approval", "tool_approval:x"], None),
        ] {
            let error = answer_request(&args(&target, by_id)).expect_err("refused");
            assert!(
                matches!(error, CliError::InvalidInput(_)),
                "{target:?}: {error}"
            );
        }
        let mut no_payload = args(&["e-1", "approval", "tool_approval:x"], None);
        no_payload.payload_json = None;
        assert!(matches!(
            answer_request(&no_payload),
            Err(CliError::InvalidInput(_))
        ));
    }

    fn http(status: u16, body: &str) -> CliError {
        CliError::Http {
            status: reqwest::StatusCode::from_u16(status).expect("a status"),
            body: body.to_owned(),
        }
    }

    #[test]
    fn a_reserved_refusal_names_the_answer_command() {
        let body = r#"{"error":"signal names under the reserved prefix 'tool_approval:' answer an agent wait","error_code":"reserved_signal_namespace","answer_kind":"approval"}"#;
        let refusal = reserved_signal_refusal("e-1", "tool_approval:0:0:c1", &http(403, body))
            .expect("a refusal");
        let text = refusal.to_string();
        assert!(text.contains("reserved prefix 'tool_approval:'"), "{text}");
        assert!(
            text.contains("harvest agents answer e-1 approval tool_approval:0:0:c1"),
            "{text}"
        );

        let no_route =
            r#"{"error":"reserved","error_code":"reserved_signal_namespace","answer_kind":null}"#;
        let text = reserved_signal_refusal("e-1", "tool_undo:x", &http(403, no_route))
            .expect("a refusal")
            .to_string();
        assert!(text.contains("no `harvest agents answer` kind"), "{text}");
    }

    #[test]
    fn any_other_error_passes_through() {
        let other_code = r#"{"error":"no","error_code":"forbidden"}"#;
        assert!(reserved_signal_refusal("e", "n", &http(403, other_code)).is_none());
        let reserved = r#"{"error":"no","error_code":"reserved_signal_namespace"}"#;
        assert!(reserved_signal_refusal("e", "n", &http(400, reserved)).is_none());
        assert!(reserved_signal_refusal("e", "n", &http(403, "not json")).is_none());
        assert!(
            reserved_signal_refusal("e", "n", &CliError::InvalidInput("x".to_owned())).is_none()
        );
    }
}
