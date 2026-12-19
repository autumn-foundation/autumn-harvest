//! Follow-ups: the agent books its own next wake-up.
//!
//! A run with [`Followups`] set offers the model the `schedule_followup`
//! tool. The workflow handles the call itself: no activity runs. When the
//! run ends, the workflow waits on a durable timer, then starts a new segment
//! in the same conversation.
//!
//! The timer is durable, so a restart keeps the wake-up. A chain cap and a
//! maximum delay stop an agent from waking itself forever.
//!
//! No person is present when a follow-up wakes. A follow-up segment is
//! therefore read-only unless [`Followups::allow_actions`] is set.
//!
//! The model wrote the prompt, maybe under the influence of a tool result.
//! It therefore never goes into a user message. It stays where the model put
//! it: in the arguments of its own `schedule_followup` call, an assistant
//! message. The segment starts with a fixed user message that the app
//! controls.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::message::ToolDefinition;

/// The name of the follow-up tool.
pub const FOLLOWUP_TOOL: &str = "schedule_followup";

/// The follow-up prompt bound of a task recorded before issue #3163, in
/// characters. A recorded setting has neither `max_prompt_chars` nor
/// `prompt_follows_cap`, so its replay applies this bound.
pub const LEGACY_MAX_PROMPT_CHARS: u32 = 2_000;

/// The default cap on follow-ups in one chain.
pub const DEFAULT_MAX_CHAIN: u32 = 10;

const fn default_max_chain() -> u32 {
    DEFAULT_MAX_CHAIN
}

/// The follow-up settings of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Followups {
    /// The longest delay a follow-up may ask for, in seconds.
    pub max_delay_secs: u64,
    /// The most follow-ups one run may chain.
    #[serde(default = "default_max_chain")]
    pub max_chain: u32,
    /// Let a follow-up segment run tools that write or act outside.
    #[serde(default)]
    pub allow_actions: bool,
    /// The longest follow-up prompt, in characters. `None` leaves the
    /// bound to `prompt_follows_cap`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_prompt_chars: Option<u32>,
    /// With no `max_prompt_chars`, bound the prompt by a share of the
    /// request cap, in bytes (issue #3163). The prompt stays in the
    /// transcript, so it shares the request with the rest.
    ///
    /// A setting recorded before issue #3163 has neither field. It decodes
    /// to `false`, so its replay keeps [`LEGACY_MAX_PROMPT_CHARS`]. Both
    /// fields are left out when unset, so the setting encodes to its
    /// recorded shape again. An activity input that carries it then
    /// matches on replay.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prompt_follows_cap: bool,
}

impl Followups {
    /// Read-only follow-ups up to `max_delay`, with the default chain cap.
    ///
    /// The shortest delay the model can ask for is one minute. A `max_delay`
    /// under one minute therefore refuses every follow-up.
    #[must_use]
    pub const fn new(max_delay: Duration) -> Self {
        Self {
            max_delay_secs: max_delay.as_secs(),
            max_chain: DEFAULT_MAX_CHAIN,
            allow_actions: false,
            max_prompt_chars: None,
            prompt_follows_cap: true,
        }
    }

    /// Let a follow-up segment run tools that write or act outside. The run
    /// must also not be read-only.
    #[must_use]
    pub const fn allow_actions(mut self) -> Self {
        self.allow_actions = true;
        self
    }

    /// Bound each follow-up prompt to `chars` characters.
    #[must_use]
    pub const fn max_prompt_chars(mut self, chars: u32) -> Self {
        self.max_prompt_chars = Some(chars);
        self
    }

    /// Set the chain cap.
    #[must_use]
    pub const fn max_chain(mut self, max_chain: u32) -> Self {
        self.max_chain = max_chain;
        self
    }
}

/// The definition the model sees.
#[must_use]
pub fn definition() -> ToolDefinition {
    ToolDefinition {
        name: FOLLOWUP_TOOL.to_owned(),
        description: "Wake yourself up later. After delay_minutes, a new turn starts \
                      in this conversation. Then act on `prompt`, your own note from \
                      this call. No person is present then. Use it to check back on \
                      something that is not ready yet."
            .to_owned(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "delay_minutes": {"type": "integer", "minimum": 1},
                "prompt": {"type": "string", "description": "What to do when you wake up."}
            },
            "required": ["delay_minutes", "prompt"]
        }),
    }
}

/// One planned follow-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Planned {
    pub(crate) delay_secs: u64,
}

/// The user message that starts a follow-up segment.
///
/// It is fixed text that the app controls. It holds no text from the model.
pub(crate) const WAKE_MESSAGE: &str = "[Scheduled follow-up] The follow-up you booked with \
`schedule_followup` is due. No person is present. Act on the prompt you gave in that call.";

/// Check one follow-up call.
///
/// `chain` counts the follow-ups that already ran. `pending` is `true` when
/// this segment already booked one. `raw_length` measures the prompt as the
/// model wrote it. A history recorded before that rule needs `false`, so
/// replay gives the same answer. `cap` is the request cap of the run. With
/// no `max_prompt_chars`, a prompt takes at most a share of it, or
/// [`LEGACY_MAX_PROMPT_CHARS`] for a setting recorded before issue #3163.
pub(crate) fn plan(
    arguments: &serde_json::Value,
    settings: &Followups,
    chain: u32,
    pending: bool,
    raw_length: bool,
    cap: u64,
) -> Result<Planned, String> {
    if pending {
        return Err("a follow-up is already scheduled in this turn".to_owned());
    }
    if chain >= settings.max_chain {
        return Err(format!(
            "no more follow-ups: this chain reached its cap of {}",
            settings.max_chain
        ));
    }
    let prompt = arguments
        .get("prompt")
        .and_then(serde_json::Value::as_str)
        .filter(|prompt| !prompt.trim().is_empty())
        .ok_or("give a `prompt` for the follow-up")?;
    // The untrimmed arguments stay in the transcript, so measure those.
    let measured = if raw_length { prompt } else { prompt.trim() };
    let chars = settings
        .max_prompt_chars
        .or(if settings.prompt_follows_cap {
            None
        } else {
            Some(LEGACY_MAX_PROMPT_CHARS)
        });
    match (chars, crate::bounds::prompt_part_budget(cap)) {
        (Some(chars), _) => {
            if measured.chars().count() > usize::try_from(chars).unwrap_or(usize::MAX) {
                return Err(format!(
                    "the follow-up prompt must be at most {chars} characters"
                ));
            }
        }
        (None, Some(bytes)) if measured.len() as u64 > bytes => {
            return Err(format!(
                "the follow-up prompt must be at most {bytes} bytes, and this one has {}",
                measured.len()
            ));
        }
        (None, _) => {}
    }
    let minutes = arguments
        .get("delay_minutes")
        .and_then(serde_json::Value::as_u64)
        .filter(|minutes| *minutes >= 1)
        .ok_or("give `delay_minutes` as a whole number of at least 1")?;
    let delay_secs = minutes.saturating_mul(60);
    if delay_secs > settings.max_delay_secs {
        return Err(format!(
            "the delay must be at most {} minutes",
            settings.max_delay_secs / 60
        ));
    }
    Ok(Planned { delay_secs })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings() -> Followups {
        Followups::new(Duration::from_secs(3_600))
            .max_chain(2)
            .max_prompt_chars(LEGACY_MAX_PROMPT_CHARS)
    }

    const MAX_PROMPT_CHARS: usize = LEGACY_MAX_PROMPT_CHARS as usize;

    fn p(
        arguments: &serde_json::Value,
        settings: &Followups,
        chain: u32,
        pending: bool,
        raw_length: bool,
    ) -> Result<Planned, String> {
        plan(arguments, settings, chain, pending, raw_length, 4_000)
    }

    /// Issue #3163: with no set bound, a prompt fits a share of the request
    /// cap. A larger cap takes a longer prompt.
    #[test]
    fn an_unset_bound_follows_the_request_cap() {
        let s = Followups::new(Duration::from_secs(3_600));
        let call = json!({"prompt": "x".repeat(5_000), "delay_minutes": 1});
        assert!(plan(&call, &s, 0, false, true, 1_000_000).is_ok());
        let error = plan(&call, &s, 0, false, true, 4_000).unwrap_err();
        assert!(error.contains("at most 1000 bytes"), "{error}");
        assert!(
            plan(&call, &s, 0, false, true, 0).is_ok(),
            "a zero cap is no cap"
        );
    }

    /// A task recorded before issue #3163 keeps the old bound on replay.
    #[test]
    fn a_recorded_setting_without_the_field_keeps_the_old_bound() {
        let recorded = json!({"max_delay_secs": 60, "max_chain": 10, "allow_actions": false});
        let old: Followups = serde_json::from_value(recorded.clone()).expect("decode");
        assert_eq!(old.max_prompt_chars, None);
        assert!(!old.prompt_follows_cap);
        assert_eq!(
            serde_json::to_value(old).expect("encode"),
            recorded,
            "a recorded setting encodes to its recorded shape"
        );
        let call = json!({"prompt": "x".repeat(2_001), "delay_minutes": 1});
        let error = plan(&call, &old, 0, false, true, 0).unwrap_err();
        assert!(error.contains("at most 2000 characters"), "{error}");

        let new = serde_json::to_value(Followups::new(Duration::from_secs(60))).expect("encode");
        let back: Followups = serde_json::from_value(new).expect("decode");
        assert_eq!(back.max_prompt_chars, None);
        assert!(back.prompt_follows_cap);
        assert!(plan(&call, &back, 0, false, true, 0).is_ok());
    }

    #[test]
    fn a_valid_call_is_planned() {
        let planned = p(
            &json!({"prompt": " check ", "delay_minutes": 5}),
            &settings(),
            0,
            false,
            true,
        )
        .unwrap();
        assert_eq!(planned.delay_secs, 300);
    }

    #[test]
    fn each_bound_is_refused_with_a_reason() {
        let s = settings();
        let ok = json!({"prompt": "p", "delay_minutes": 5});
        assert!(
            p(&ok, &s, 0, true, true)
                .unwrap_err()
                .contains("already scheduled")
        );
        assert!(p(&ok, &s, 2, false, true).unwrap_err().contains("cap of 2"));
        assert!(
            p(&json!({"delay_minutes": 5}), &s, 0, false, true)
                .unwrap_err()
                .contains("prompt")
        );
        assert!(
            p(&json!({"prompt": "p"}), &s, 0, false, true)
                .unwrap_err()
                .contains("delay_minutes")
        );
        assert!(
            p(
                &json!({"prompt": "p", "delay_minutes": 0}),
                &s,
                0,
                false,
                true
            )
            .is_err()
        );
        assert!(
            p(
                &json!({"prompt": "p", "delay_minutes": 61}),
                &s,
                0,
                false,
                true
            )
            .unwrap_err()
            .contains("at most 60 minutes")
        );
        let long = "x".repeat(MAX_PROMPT_CHARS + 1);
        assert!(
            p(
                &json!({"prompt": long, "delay_minutes": 1}),
                &s,
                0,
                false,
                true
            )
            .is_err()
        );
    }

    #[test]
    fn padding_counts_toward_the_prompt_limit() {
        let padded = format!("p{}", " ".repeat(MAX_PROMPT_CHARS));
        let call = json!({"prompt": padded, "delay_minutes": 1});
        let error = p(&call, &settings(), 0, false, true).unwrap_err();
        assert!(error.contains("characters"), "{error}");
    }

    #[test]
    fn a_history_before_the_raw_rule_measures_the_trimmed_prompt() {
        let padded = format!("p{}", " ".repeat(MAX_PROMPT_CHARS));
        let call = json!({"prompt": padded, "delay_minutes": 1});
        assert!(p(&call, &settings(), 0, false, false).is_ok());
    }

    #[test]
    fn padding_up_to_the_limit_is_accepted() {
        let at_limit = format!("p{}", " ".repeat(MAX_PROMPT_CHARS - 1));
        let call = json!({"prompt": at_limit, "delay_minutes": 1});
        assert!(p(&call, &settings(), 0, false, true).is_ok());
    }

    #[test]
    fn a_blank_prompt_is_refused() {
        let call = json!({"prompt": " \n\t ", "delay_minutes": 1});
        let error = p(&call, &settings(), 0, false, true).unwrap_err();
        assert!(error.contains("prompt"), "{error}");
    }

    #[test]
    fn the_definition_names_the_tool() {
        assert_eq!(definition().name, FOLLOWUP_TOOL);
    }
}
