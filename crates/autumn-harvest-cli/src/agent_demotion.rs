//! `harvest agents demotion clear`: clear a demotion of a durable agent
//! (issue #3005).
//!
//! A tool that lies about its class gets a demotion entry in the agent
//! state. The gate then reads each call of the tool at the top cell, and a
//! waiver of the tool matches nothing. Only an operator clear ends the
//! demotion. The command does two things:
//!
//! 1. It reads the state with
//!    `GET /workflows/by-id/agent/{id}/query/harvest.entity.state`.
//! 2. It sends one checked clear for each entry that it names, to
//!    `POST /workflows/by-id/agent/{id}/agent-answers/demotion/tool_demotion:clear`.
//!
//! Each clear carries the count of the entry that the command read. The
//! agent applies the clear only when that count still holds. So a clear
//! never erases a violation that came after the read. A cleared entry stays
//! in the state with its count and `cleared`, and the command skips it. There is no clear-all
//! target: `--all` sends one checked clear for each entry. The route needs
//! the answer grant, and it records the actor of the request as
//! `cleared_by`. The agent applies a clear at the start of its next work op.

use serde_json::{Map, Value, json};

use crate::{ApiRequest, Cli, CliError, execute_request, path_segment};

/// The one signal name that clears a demotion. It is
/// `autumn_harvest_agent::SIGNAL_DEMOTION_CLEAR`.
pub const SIGNAL_DEMOTION_CLEAR: &str = "tool_demotion:clear";

/// The `harvest agents demotion` subcommands.
#[derive(Debug, clap::Subcommand)]
pub enum DemotionCommand {
    /// Clear one demotion of an agent, or each demotion with `--all`.
    ///
    /// The command reads the state of the agent, then sends one checked
    /// clear for each entry. A clear applies only when the count that the
    /// command read still holds. The agent applies it at the start
    /// of its next work op. The route needs the admin scope, or a role that
    /// names it.
    Clear(ClearArgs),
}

/// The arguments of `harvest agents demotion clear`.
#[derive(Debug, clap::Args)]
#[command(group(
    clap::ArgGroup::new("entry")
        .required(true)
        .multiple(false)
        .args(["tool", "mcp", "all"])
))]
pub struct ClearArgs {
    /// The agent id, `<kind>/<name>`.
    pub agent_id: String,
    /// The name of a compiled-in tool.
    #[arg(long)]
    pub tool: Option<String>,
    /// One entry of an imported tool: its server, its name and the digest
    /// of its manifest entry.
    #[arg(long, num_args = 3, value_names = ["SERVER", "TOOL", "DIGEST"])]
    pub mcp: Option<Vec<String>>,
    /// Clear each entry that the state holds, with one checked clear each.
    #[arg(long)]
    pub all: bool,
    /// Why the operator clears the demotion.
    #[arg(long)]
    pub reason: Option<String>,
}

/// The key of a compiled-in tool. It is `autumn_harvest_agent::native_key`.
fn native_key(tool: &str) -> String {
    format!("native:{tool}")
}

/// The key of one entry of an imported tool. It is
/// `autumn_harvest_agent::reversibility::mcp_key`: `mcp:` and the JSON
/// array of the three parts.
fn mcp_key(server: &str, tool: &str, entry_digest: &str) -> String {
    format!("mcp:{}", json!([server, tool, entry_digest]))
}

/// The clear target of the entry `key` with the count `violations`.
///
/// Returns `None` for a key that this command cannot parse.
fn target_of(key: &str, violations: u64) -> Option<Value> {
    if let Some(tool) = key.strip_prefix("native:") {
        return Some(json!({"kind": "native", "tool": tool, "violations": violations}));
    }
    let parts: Vec<String> = serde_json::from_str(key.strip_prefix("mcp:")?).ok()?;
    let [server, tool, entry_digest] = parts.as_slice() else {
        return None;
    };
    Some(json!({
        "kind": "mcp",
        "server": server,
        "tool": tool,
        "entry_digest": entry_digest,
        "violations": violations,
    }))
}

/// The demotions of a state query answer. An absent map is empty.
///
/// A cleared entry stays in the state with its count. It holds no
/// violation after its clear, so it is not a demotion and is left out.
fn demotions(answer: &Value) -> Map<String, Value> {
    let state = answer.get("result").unwrap_or(answer);
    state
        .get("demoted")
        .and_then(Value::as_object)
        .map(|map| {
            map.iter()
                .filter(|(_, entry)| active(entry))
                .map(|(key, entry)| (key.clone(), entry.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// The entry holds a violation after its last clear. An entry that does
/// not parse counts as active, so the CLI reports it.
fn active(entry: &Value) -> bool {
    let cleared = entry.get("cleared").and_then(Value::as_u64).unwrap_or(0);
    count_of(entry).is_none_or(|violations| violations > cleared)
}

/// The count of one demotion entry.
fn count_of(entry: &Value) -> Option<u64> {
    entry.get("violations").and_then(Value::as_u64)
}

/// The clear targets of `args`, built from the state query answer `answer`.
///
/// Each target carries the count that the state holds.
///
/// # Errors
///
/// Returns an error for a named entry that the state does not hold, and for
/// an entry whose key or count does not parse.
pub fn clear_targets(answer: &Value, args: &ClearArgs) -> Result<Vec<Value>, CliError> {
    let demoted = demotions(answer);
    let keys: Vec<String> = if args.all {
        demoted.keys().cloned().collect()
    } else if let Some(tool) = &args.tool {
        vec![native_key(tool)]
    } else if let Some([server, tool, digest]) = args.mcp.as_deref() {
        vec![mcp_key(server, tool, digest)]
    } else {
        return Err(CliError::InvalidInput(
            "give --tool <NAME>, --mcp <SERVER> <TOOL> <DIGEST> or --all".to_owned(),
        ));
    };
    keys.iter()
        .map(|key| {
            let entry = demoted.get(key).ok_or_else(|| {
                CliError::InvalidInput(format!(
                    "agent '{}' has no demotion of {key}",
                    args.agent_id
                ))
            })?;
            count_of(entry)
                .and_then(|violations| target_of(key, violations))
                .ok_or_else(|| {
                    CliError::InvalidInput(format!("the demotion entry {key} does not parse"))
                })
        })
        .collect()
}

/// The by-id request of one clear of `target`.
#[must_use]
pub fn clear_request(agent_id: &str, target: Value, reason: Option<&str>) -> ApiRequest {
    let mut body = Map::new();
    body.insert("target".to_owned(), target);
    if let Some(reason) = reason {
        body.insert("reason".to_owned(), json!(reason));
    }
    let path = format!(
        "/workflows/by-id/{}/{}/agent-answers/demotion/{}",
        crate::agents::AGENT_WORKFLOW,
        path_segment(agent_id),
        path_segment(SIGNAL_DEMOTION_CLEAR)
    );
    ApiRequest::post(path, Some(Value::Object(body)))
}

/// The request of the state read of `agent_id`.
fn state_request(agent_id: &str) -> ApiRequest {
    ApiRequest::get(format!(
        "/workflows/by-id/{}/{}/query/{}",
        crate::agents::AGENT_WORKFLOW,
        path_segment(agent_id),
        autumn_harvest::entity::ENTITY_STATE_QUERY
    ))
}

/// Run `harvest agents demotion clear` and print one report.
///
/// # Errors
///
/// Returns an error when the state read fails, when [`clear_targets`]
/// refuses, or when a clear request fails. The clears before a failed one
/// stay sent.
pub async fn run_demotion_clear(cli: &Cli, args: &ClearArgs) -> Result<(), CliError> {
    let answer = execute_request(cli, &state_request(&args.agent_id)).await?;
    let mut sent = Vec::new();
    for target in clear_targets(&answer, args)? {
        let request = clear_request(&args.agent_id, target.clone(), args.reason.as_deref());
        let response = execute_request(cli, &request).await?;
        sent.push(json!({"target": target, "response": response}));
    }
    let report = json!({
        "agent_id": args.agent_id,
        "clears_sent": sent,
        "note": "the agent applies each clear at the start of its next work op",
    });
    println!("{}", crate::format_output(&report, cli.output)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(tool: Option<&str>, mcp: Option<[&str; 3]>, all: bool) -> ClearArgs {
        ClearArgs {
            agent_id: "support/ada".to_owned(),
            tool: tool.map(str::to_owned),
            mcp: mcp.map(|parts| parts.iter().map(|s| (*s).to_owned()).collect()),
            all,
            reason: None,
        }
    }

    fn state() -> Value {
        json!({"result": {"demoted": {
            "native:send": {"violations": 2},
            r#"mcp:["mail:eu","post","d1"]"#: {"violations": 1},
        }}})
    }

    #[test]
    fn a_clear_carries_the_count_that_it_read() {
        let targets = clear_targets(&state(), &args(Some("send"), None, false)).expect("one");
        assert_eq!(
            targets,
            vec![json!({"kind": "native", "tool": "send", "violations": 2})]
        );
        let targets = clear_targets(
            &state(),
            &args(None, Some(["mail:eu", "post", "d1"]), false),
        )
        .expect("one");
        assert_eq!(
            targets,
            vec![json!({
                "kind": "mcp", "server": "mail:eu", "tool": "post",
                "entry_digest": "d1", "violations": 1,
            })]
        );
        let targets = clear_targets(&state(), &args(None, None, true)).expect("each");
        assert_eq!(targets.len(), 2);
    }

    #[test]
    fn a_missing_entry_sends_nothing() {
        let error = clear_targets(&state(), &args(Some("post"), None, false)).expect_err("none");
        assert!(error.to_string().contains("native:post"), "{error}");
        let empty = json!({"result": {}});
        assert_eq!(
            clear_targets(&empty, &args(None, None, true)).expect("none"),
            Vec::<Value>::new()
        );
    }

    /// A cleared entry stays in the state with its count. It is not a
    /// demotion, so the CLI sends no clear for it (issue #3005).
    #[test]
    fn a_cleared_entry_sends_nothing() {
        let state = json!({"result": {"demoted": {
            "native:send": {"violations": 2, "cleared": 2},
            "native:post": {"violations": 3, "cleared": 1},
        }}});
        let error = clear_targets(&state, &args(Some("send"), None, false)).expect_err("none");
        assert!(
            error.to_string().contains("no demotion of native:send"),
            "{error}"
        );
        assert_eq!(
            clear_targets(&state, &args(None, None, true)).expect("one"),
            vec![json!({"kind": "native", "tool": "post", "violations": 3})]
        );
    }

    #[test]
    fn a_clear_posts_to_the_by_id_demotion_route() {
        let target = json!({"kind": "native", "tool": "send", "violations": 2});
        let request = clear_request("support/ada", target.clone(), Some("fixed"));
        assert_eq!(
            request.path,
            "/workflows/by-id/agent/support%2Fada/agent-answers/demotion/tool_demotion:clear"
        );
        assert_eq!(
            request.body,
            Some(json!({"target": target, "reason": "fixed"}))
        );
    }
}
