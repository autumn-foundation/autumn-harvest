//! Skills: domain know-how that a run loads on demand (issue #2373).
//!
//! A skill has a name, a one-line summary and a body. The system prompt
//! lists each name and summary under [`SKILLS_HEADING`]. It never holds a
//! body. A run with skills gets the [`LOAD_SKILL_TOOL`] tool. A call returns
//! the body as an ordinary recorded `agent_tool_call`, so replay reads it
//! from history. The design is in `docs/design/DESIGN-2373.md`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::AgentError;
use crate::harness::{cut_bytes, max_tool_result_bytes};
use crate::mesh::valid_name;
use crate::message::ToolDefinition;
use crate::model::BoxFuture;
use crate::reversibility::{Builtin, Reversibility};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::SkillLookup;

/// The name of the tool that loads a skill. The harness never shows an app
/// tool with this name.
pub const LOAD_SKILL_TOOL: &str = "load_skill";

/// The heading of the skill list in the system prompt.
pub const SKILLS_HEADING: &str = "## Skills";

/// The text of one skill.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillText {
    /// One line that tells the model when to load the skill. The system
    /// prompt holds it.
    pub summary: String,
    /// The know-how. Only a `load_skill` call returns it.
    pub body: String,
}

impl SkillText {
    /// A skill with `summary` and `body`.
    #[must_use]
    pub fn new(summary: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            summary: summary.into(),
            body: body.into(),
        }
    }
}

/// Why the skill `name` with `text` is not valid, or `Ok`.
///
/// A name follows [`valid_name`]. It joins the system prompt, so it carries
/// no other text. A summary is one line with no control or format
/// character, so it cannot hide text from a person who reads the prompt.
///
/// No count, summary length or body size is checked (issue #3163). The
/// listing fits the request cap when the prompt is built, and a
/// `load_skill` call cuts a body to its room in the request.
///
/// # Errors
///
/// Returns the reason as a static text.
pub fn check(name: &str, text: &SkillText) -> Result<(), &'static str> {
    if !valid_name(name) {
        Err("the name must hold 1 to 64 of a-z, 0-9, _ and -")
    } else if text.summary.trim().is_empty() {
        Err("the summary is empty")
    } else if text.summary.contains(['\n', '\r']) {
        Err("the summary has a line break")
    } else if text.summary.chars().any(hidden) {
        Err("the summary has a control or format character")
    } else {
        Ok(())
    }
}

/// Whether `c` can break a line or hide text from a reader. Such a
/// character is a control character, a line separator or a direction mark.
const fn hidden(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}' | '\u{2029}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
        )
}

/// The first skill of `skills` that is not valid, with the reason.
pub(crate) fn first_invalid(
    skills: &BTreeMap<String, SkillText>,
) -> Option<(&String, &'static str)> {
    skills
        .iter()
        .find_map(|(name, text)| check(name, text).err().map(|reason| (name, reason)))
}

/// The skill list of the system prompt, or `None` with no skills. It holds
/// each name and summary, in name order. It holds no body.
///
/// `budget` is the most bytes of the list, or `None` for no bound. The list
/// cuts back in steps, never all at once (issue #3163). First a skill shows
/// its name and summary. When the next full line does not fit, each later
/// skill shows its name only. When a name does not fit, the skill is left
/// out. A last line then counts what was left out, so the model knows the
/// list is short. The note can pass the budget by its own few bytes.
pub(crate) fn listing(
    skills: &BTreeMap<String, SkillText>,
    budget: Option<usize>,
) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let budget = budget.unwrap_or(usize::MAX);
    let mut text =
        format!("{SKILLS_HEADING}\n\nCall `{LOAD_SKILL_TOOL}` with a name to read a skill.\n");
    let mut bare = 0_usize;
    let mut unlisted = 0_usize;
    for (name, skill) in skills {
        let full = format!("\n- `{name}`: {}", skill.summary);
        let short = format!("\n- `{name}`");
        if bare == 0 && unlisted == 0 && text.len().saturating_add(full.len()) <= budget {
            text.push_str(&full);
        } else if unlisted == 0 && text.len().saturating_add(short.len()) <= budget {
            text.push_str(&short);
            bare = bare.saturating_add(1);
        } else {
            unlisted = unlisted.saturating_add(1);
        }
    }
    if bare > 0 || unlisted > 0 {
        // A write to a `String` cannot fail.
        let _ = write!(
            text,
            "\n\nThe request has no room for the whole list: {bare} skills show no \
             summary, and {unlisted} skills are not listed."
        );
    }
    Some(text)
}

/// The bytes that the skill list may take in a request under `cap`, or
/// `None` for a cap of zero, which is no cap.
#[must_use]
pub(crate) fn listing_budget(cap: u64) -> Option<usize> {
    crate::bounds::prompt_part_budget(cap).map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX))
}

/// The skill name that a `load_skill` call asks for, if any.
pub(crate) fn requested(arguments: &serde_json::Value) -> Option<&str> {
    arguments.get("name").and_then(serde_json::Value::as_str)
}

/// What `skills` hold for a `load_skill` call with `arguments`.
///
/// `room` is the space that the request cap leaves for the body, in bytes.
/// JSON can escape one byte into six, so the body keeps a sixth of it. A
/// room of zero means no cap.
pub(crate) fn lookup(
    skills: &BTreeMap<String, SkillText>,
    arguments: &serde_json::Value,
    room: u64,
) -> SkillLookup {
    requested(arguments)
        .and_then(|name| skills.get(name))
        .map_or(SkillLookup::Missing, |skill| {
            let max = max_tool_result_bytes(room);
            SkillLookup::Found(cut_bytes(skill.body.clone(), max))
        })
}

/// The description of the `load_skill` tool.
const SKILL_TOOL_DESCRIPTION: &str =
    "Load the text of one skill. The system prompt lists the skills.";

/// The definition of the `load_skill` tool.
pub(crate) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: LOAD_SKILL_TOOL.to_owned(),
        description: SKILL_TOOL_DESCRIPTION.to_owned(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "The name of the skill."}
            },
            "required": ["name"],
            "additionalProperties": false
        }),
    }
}

/// The built-in `load_skill` tool.
///
/// The harness adds it to each run with skills. An app tool of the same name
/// never shows, so adding this one to a harness changes nothing. A caller
/// reads its declarations, such as
/// [`declared_class`](crate::reversibility::declared_class).
#[must_use]
pub fn load_skill_tool() -> Arc<dyn Tool> {
    Arc::new(SkillTool)
}

/// The built-in `load_skill` tool, for the decision of a turn.
///
/// Its effect is [`ToolEffect::ReadOnly`]. The harness answers a call from
/// [`ToolCallRequest::skill`](crate::ToolCallRequest), so
/// [`execute`](Tool::execute) never runs.
#[derive(Debug)]
pub(crate) struct SkillTool;

impl Tool for SkillTool {
    fn name(&self) -> &str {
        LOAD_SKILL_TOOL
    }

    fn description(&self) -> &'static str {
        SKILL_TOOL_DESCRIPTION
    }

    fn input_schema(&self) -> serde_json::Value {
        definition().input_schema
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    /// A call reads only the skills of the run, so it changes nothing.
    fn reversibility(&self) -> Reversibility {
        Reversibility::Clean
    }

    fn idempotent(&self) -> bool {
        true
    }

    fn retriable(&self) -> bool {
        true
    }

    /// The marker puts the tool on the `HarnessVerified` list (issue
    /// #2990).
    fn builtin(&self) -> Option<Builtin> {
        Some(Builtin::entry::<Self>(LOAD_SKILL_TOOL))
    }

    fn execute<'a>(
        &'a self,
        _input: serde_json::Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
        // The method never acts, so its error is a refusal (issue #3012).
        let err = AgentError::refused("load_skill reads the tool-call input, not this method");
        Box::pin(std::future::ready(Err(err)))
    }

    fn definition(&self) -> ToolDefinition {
        definition()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn skills() -> BTreeMap<String, SkillText> {
        BTreeMap::from([
            ("triage".to_owned(), SkillText::new("Sort.", "Step one.")),
            (
                "refund".to_owned(),
                SkillText::new("Pay.", "x".repeat(10_000)),
            ),
        ])
    }

    #[test]
    fn the_listing_holds_names_and_summaries_only() {
        let text = listing(&skills(), None).expect("two skills");
        assert_eq!(
            text,
            "## Skills\n\nCall `load_skill` with a name to read a skill.\n\n- `refund`: Pay.\n- `triage`: Sort."
        );
        assert_eq!(listing(&BTreeMap::new(), None), None);
        assert_eq!(listing(&skills(), Some(text.len())), Some(text));
    }

    /// Issue #3163: a list over its budget cuts back in steps and says what
    /// it left out. It never drops the whole list.
    #[test]
    fn a_long_listing_cuts_back_in_steps() {
        let many: BTreeMap<String, SkillText> = (0..100)
            .map(|i| (format!("s{i:03}"), SkillText::new("x".repeat(100), "b")))
            .collect();
        let full = listing(&many, None).expect("skills");
        assert!(full.contains("- `s099`: "), "every skill is listed");
        let budget = 2_000;
        let cut = listing(&many, Some(budget)).expect("skills");
        assert!(
            cut.contains("- `s000`: x"),
            "the first skill keeps its summary"
        );
        let bare = cut
            .lines()
            .filter(|line| line.starts_with("- `") && line.ends_with('`'));
        assert!(bare.count() > 0, "later skills keep their names");
        assert!(cut.contains("skills show no summary"), "{cut}");
        let note = cut.rfind("\n\n").expect("a note");
        assert!(note <= budget, "the list without its note fits the budget");
        let tiny = listing(&many, Some(1)).expect("skills");
        assert!(tiny.ends_with("0 skills show no summary, and 100 skills are not listed."));
    }

    #[test]
    fn the_listing_budget_is_a_share_of_the_cap() {
        assert_eq!(listing_budget(0), None);
        assert_eq!(listing_budget(4_000), Some(1_000));
    }

    #[test]
    fn a_lookup_finds_a_body_or_reports_it_missing() {
        let skills = skills();
        assert_eq!(
            lookup(&skills, &json!({"name": "triage"}), 0),
            SkillLookup::Found("Step one.".to_owned())
        );
        assert_eq!(
            lookup(&skills, &json!({"name": "nope"}), 0),
            SkillLookup::Missing
        );
        assert_eq!(
            lookup(&skills, &json!({"skill": "triage"}), 0),
            SkillLookup::Missing
        );
        assert_eq!(lookup(&skills, &json!("triage"), 0), SkillLookup::Missing);
    }

    #[test]
    fn a_lookup_cuts_the_body_to_its_room() {
        let SkillLookup::Found(body) = lookup(&skills(), &json!({"name": "refund"}), 2_048) else {
            panic!("refund is found");
        };
        assert!(body.len() <= max_tool_result_bytes(2_048), "{}", body.len());
        assert!(body.ends_with("…[truncated]"));
    }

    #[test]
    fn a_summary_with_a_hidden_character_is_not_valid() {
        for summary in [
            "a\u{2028}b",
            "a\u{202e}b",
            "a\u{1b}[31mb",
            "a\tb",
            "a\u{85}b",
        ] {
            assert_eq!(
                check("triage", &SkillText::new(summary, "b")),
                Err("the summary has a control or format character"),
                "{summary:?}"
            );
        }
        assert_eq!(
            check("triage", &SkillText::new("Sort — fast.", "b")),
            Ok(())
        );
    }

    /// Issue #3163: no count, summary length or body size makes a skill
    /// set invalid.
    #[test]
    fn a_skill_set_has_no_fixed_size() {
        let large = SkillText::new("s".repeat(1_000), "x".repeat(256 * 1024));
        assert_eq!(check("triage", &large), Ok(()));
        let many: BTreeMap<String, SkillText> = (0..500)
            .map(|i| (format!("s{i:03}"), SkillText::new("Sort.", "b")))
            .collect();
        assert_eq!(first_invalid(&many), None);
    }

    #[test]
    fn the_tool_only_reads_and_never_runs() {
        assert_eq!(SkillTool.effect(), ToolEffect::ReadOnly);
        assert_eq!(SkillTool.definition(), definition());
        assert!(!SkillTool.interruptible() && !SkillTool.uses_workspace());
        let ctx = ToolContext::new(crate::message::RunId::new("r"), "c");
        let ran = futures::executor::block_on(SkillTool.execute(json!({}), &ctx));
        assert!(ran.is_err());
    }
}
