//! End-user authorization for tool calls (issue #2954).
//!
//! A run can act for one end user, its [`Principal`]. Each tool call sees it
//! in [`ToolContext::principal`](crate::ToolContext::principal). A tool that
//! calls a third-party API for that user reads the credential of the user,
//! for example a San Mateo grant.
//!
//! The user may not have connected the account yet. The tool then returns
//! [`AgentError::authorization_required`](crate::AgentError::authorization_required).
//! The loop parks the call on a durable signal. It sends one
//! [`AuthorizationNotice`](crate::AuthorizationNotice) through the app
//! [`Delivery`](crate::Delivery), so the app can show the connect link to the
//! user. The answer [`AuthorizationAnswer::Connected`] runs the same call
//! again, with the same idempotency key. Any other end refuses the call, and
//! the model reads the link.
//!
//! The resume never skips the check of the tool. The tool runs again and
//! reads the credential again. A false `connected` answer therefore costs one
//! more ask, never a call without a credential.
//!
//! [`ask_step`] and [`resume_step`] are the kernel of the wait.
//! `formal/verus/src/agent_authorization.rs` proves three properties for
//! every input:
//!
//! - a call runs at most [`MAX_AUTHORIZATION_WAITS`] + 1 times;
//! - only a `connected` answer runs a call again;
//! - a run that cannot wait never parks a call.

use serde::{Deserialize, Serialize};

use crate::harness::cut_bytes;

/// The most connect waits of one tool call.
///
/// A tool that asks again after each `connected` answer cannot hold a run
/// for ever. After this many waits, the next ask refuses the call.
pub const MAX_AUTHORIZATION_WAITS: u32 = 3;

/// The default time a call waits for the user to connect: one hour.
pub const DEFAULT_AUTHORIZATION_TIMEOUT_SECS: u64 = 3_600;

/// The prefix of every authorization signal name.
pub const SIGNAL_TOOL_AUTHORIZATION: &str = "tool_authorization";

/// The error text of a call that asks for an authorization. The model reads
/// it as the `error` key of the result.
pub const AUTHORIZATION_REQUIRED: &str = "authorization_required";

/// The longest integration name, in bytes.
pub const MAX_INTEGRATION_BYTES: usize = 128;

/// The longest connect URL, in bytes.
pub const MAX_CONNECT_URL_BYTES: usize = 2_048;

/// The cut of the reason of a request, in bytes.
pub const MAX_AUTHORIZATION_REASON_BYTES: usize = 256;

/// The id of an end user. The app picks it. San Mateo calls it the end user
/// id of a grant.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EndUserId(String);

impl EndUserId {
    /// Wrap an id.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// The id as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The end user that a run acts for.
///
/// The app sets it when it starts the run. The model never sets it. A
/// delegated child keeps the principal of its parent. A durable peer does
/// not get it, because a peer acts for its own owner.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Principal {
    /// The end user.
    pub end_user_id: EndUserId,
}

impl Principal {
    /// The principal of the end user `id`.
    #[must_use]
    pub fn end_user(id: impl Into<String>) -> Self {
        Self {
            end_user_id: EndUserId::new(id),
        }
    }
}

/// What a tool needs before it can run: a connected account of the end
/// user.
///
/// The tool builds it. The model never sets a field. The record goes into
/// workflow history, so it must hold no secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationRequest {
    /// The integration to connect, such as `github`.
    pub integration: String,
    /// The page of the app where the user connects the account.
    ///
    /// The page signs the user in and checks that the user is the principal
    /// of the run. Put no token in it. San Mateo ADR 0016 describes the
    /// page for a grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_url: Option<String>,
    /// Why the tool asks, for the user and the model. It is cut to
    /// [`MAX_AUTHORIZATION_REASON_BYTES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl AuthorizationRequest {
    /// A request to connect `integration`.
    #[must_use]
    pub fn new(integration: impl Into<String>) -> Self {
        Self {
            integration: integration.into(),
            connect_url: None,
            reason: None,
        }
    }

    /// Set the connect page. See [`connect_url`](Self::connect_url).
    #[must_use]
    pub fn connect_url(mut self, url: impl Into<String>) -> Self {
        self.connect_url = Some(url.into());
        self
    }

    /// Set the reason. See [`reason`](Self::reason).
    #[must_use]
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// Check the request, and cut the reason.
    ///
    /// # Errors
    ///
    /// Returns the reason when the integration is empty or too long. It also
    /// fails when the connect URL is too long or is not an `http` or `https`
    /// URL. A link of another scheme, such as `javascript:`, is never shown
    /// to a user.
    pub fn checked(mut self) -> Result<Self, String> {
        if self.integration.is_empty() || self.integration.len() > MAX_INTEGRATION_BYTES {
            return Err(format!(
                "an authorization request names an integration of 1 to {MAX_INTEGRATION_BYTES} bytes"
            ));
        }
        if let Some(url) = &self.connect_url {
            if url.len() > MAX_CONNECT_URL_BYTES {
                return Err(format!(
                    "the connect URL of an authorization request is over {MAX_CONNECT_URL_BYTES} bytes"
                ));
            }
            if !web_url(url) {
                return Err(
                    "the connect URL of an authorization request is not an http or https URL"
                        .to_owned(),
                );
            }
        }
        self.reason = self
            .reason
            .map(|reason| cut_bytes(reason, MAX_AUTHORIZATION_REASON_BYTES));
        Ok(self)
    }

    /// The result text that the model reads when the call does not run.
    #[must_use]
    pub fn refusal(&self, why: &str) -> String {
        serde_json::json!({
            "error": AUTHORIZATION_REQUIRED,
            "integration": self.integration,
            "connect_url": self.connect_url,
            "reason": self.reason,
            "detail": why,
        })
        .to_string()
    }
}

/// Whether `url` starts with `http://` or `https://`, in any case.
fn web_url(url: &str) -> bool {
    let lower = url.get(..8).unwrap_or(url).to_ascii_lowercase();
    lower.starts_with("https://") || lower.starts_with("http://")
}

/// The answer that ends one connect wait. It is the signal payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AuthorizationAnswer {
    /// The user connected the account. The call runs again.
    Connected,
    /// The user does not connect the account. The model reads the reason.
    Declined {
        /// Why, for the model.
        #[serde(default)]
        reason: String,
    },
}

/// The signal name that ends one connect wait.
///
/// `round` and `position` identify the call, as in an approval name. `wait`
/// counts the earlier waits of the call, so a late answer to one wait never
/// ends the next wait of the same call.
#[must_use]
pub fn authorization_signal(round: u32, position: usize, wait: u32, call_id: &str) -> String {
    format!("{SIGNAL_TOOL_AUTHORIZATION}:{round}:{position}:{wait}:{call_id}")
}

/// The tool-call id that one authorization signal name names.
///
/// Returns `None` for a name that is not an authorization signal.
#[must_use]
pub fn authorization_call_id(signal_name: &str) -> Option<&str> {
    let mut parts = signal_name.splitn(5, ':');
    if parts.next()? != SIGNAL_TOOL_AUTHORIZATION {
        return None;
    }
    parts.next()?.parse::<u32>().ok()?;
    parts.next()?.parse::<usize>().ok()?;
    parts.next()?.parse::<u32>().ok()?;
    parts.next()
}

/// What the loop does when a call asks for an authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskStep {
    /// Park the call and wait for the answer.
    Wait,
    /// Refuse the call. The model reads the link.
    Refuse,
}

/// How one connect wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitEnd {
    /// The answer was [`AuthorizationAnswer::Connected`].
    Connected,
    /// The answer was [`AuthorizationAnswer::Declined`].
    Declined,
    /// The payload was not an [`AuthorizationAnswer`].
    Unreadable,
    /// No answer arrived before the deadline.
    TimedOut,
    /// A person interrupted the op of a durable agent.
    Interrupted,
}

/// What the loop does when a connect wait ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeStep {
    /// Run the call again.
    Retry,
    /// Refuse the call.
    Refuse,
}

/// The step after a call asks, when it waited `waits` times before.
///
/// A run that cannot wait refuses at once: a probe, or an unattended run
/// that no person watches. A call that used its waits refuses too.
/// `formal/verus/src/agent_authorization.rs` proves the function for every
/// input.
#[must_use]
pub const fn ask_step(waits: u32, can_wait: bool) -> AskStep {
    if can_wait && waits < MAX_AUTHORIZATION_WAITS {
        AskStep::Wait
    } else {
        AskStep::Refuse
    }
}

/// The step after a connect wait ends. Only a `connected` answer runs the
/// call again. `formal/verus/src/agent_authorization.rs` proves the
/// function for every input.
#[must_use]
pub const fn resume_step(end: WaitEnd) -> ResumeStep {
    match end {
        WaitEnd::Connected => ResumeStep::Retry,
        WaitEnd::Declined | WaitEnd::Unreadable | WaitEnd::TimedOut | WaitEnd::Interrupted => {
            ResumeStep::Refuse
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    /// The runs of one call whose tool asks each time, under `ends`.
    fn runs(can_wait: bool, ends: &[WaitEnd]) -> usize {
        let mut waits = 0;
        let mut runs = 1;
        let mut ends = ends.iter();
        loop {
            if ask_step(waits, can_wait) == AskStep::Refuse {
                return runs;
            }
            let Some(end) = ends.next() else {
                return runs;
            };
            match resume_step(*end) {
                ResumeStep::Retry => {
                    waits += 1;
                    runs += 1;
                }
                ResumeStep::Refuse => return runs,
            }
        }
    }

    fn any_end() -> impl Strategy<Value = WaitEnd> {
        prop_oneof![
            Just(WaitEnd::Connected),
            Just(WaitEnd::Declined),
            Just(WaitEnd::Unreadable),
            Just(WaitEnd::TimedOut),
            Just(WaitEnd::Interrupted),
        ]
    }

    #[test]
    fn a_name_gives_back_its_call_id() {
        let name = authorization_signal(2, 1, 0, "toolu_1");
        assert_eq!(name, "tool_authorization:2:1:0:toolu_1");
        assert_eq!(authorization_call_id(&name), Some("toolu_1"));
        assert_eq!(
            authorization_call_id(&authorization_signal(0, 0, 3, "a:b")),
            Some("a:b")
        );
    }

    #[test]
    fn a_foreign_or_malformed_name_has_no_call_id() {
        assert_eq!(authorization_call_id("tool_approval:1:0:x"), None);
        assert_eq!(authorization_call_id("tool_authorization:1:0:0"), None);
        assert_eq!(authorization_call_id("tool_authorization:x:0:0:id"), None);
        assert_eq!(authorization_call_id("tool_authorization:1:y:0:id"), None);
        assert_eq!(authorization_call_id("tool_authorization:1:0:z:id"), None);
        assert_eq!(authorization_call_id(""), None);
    }

    #[test]
    fn each_wait_of_a_call_has_its_own_name() {
        let first = authorization_signal(4, 0, 0, "c");
        let second = authorization_signal(4, 0, 1, "c");
        assert_ne!(first, second);
    }

    #[test]
    fn an_answer_has_a_tagged_wire_shape() {
        let connected = serde_json::to_value(AuthorizationAnswer::Connected).unwrap();
        assert_eq!(connected, json!({"outcome": "connected"}));
        let declined: AuthorizationAnswer =
            serde_json::from_value(json!({"outcome": "declined"})).unwrap();
        assert_eq!(
            declined,
            AuthorizationAnswer::Declined {
                reason: String::new()
            }
        );
    }

    #[test]
    fn a_request_checks_its_integration_and_its_link() {
        assert!(AuthorizationRequest::new("").checked().is_err());
        let long = "x".repeat(MAX_INTEGRATION_BYTES + 1);
        assert!(AuthorizationRequest::new(long).checked().is_err());
        let script = AuthorizationRequest::new("github").connect_url("javascript:alert(1)");
        assert!(script.checked().is_err());
        let huge = format!("https://a/{}", "p".repeat(MAX_CONNECT_URL_BYTES));
        assert!(
            AuthorizationRequest::new("github")
                .connect_url(huge)
                .checked()
                .is_err()
        );
        for url in ["https://app.example/connect", "HTTP://localhost:3000/c"] {
            let ok = AuthorizationRequest::new("github").connect_url(url);
            assert!(ok.checked().is_ok(), "{url}");
        }
        assert!(AuthorizationRequest::new("github").checked().is_ok());
    }

    #[test]
    fn a_request_cuts_its_reason() {
        let request = AuthorizationRequest::new("github")
            .reason("r".repeat(MAX_AUTHORIZATION_REASON_BYTES * 2))
            .checked()
            .unwrap();
        let reason = request.reason.unwrap();
        assert!(
            reason.len() <= MAX_AUTHORIZATION_REASON_BYTES,
            "{}",
            reason.len()
        );
    }

    #[test]
    fn a_refusal_names_the_link_for_the_model() {
        let request = AuthorizationRequest::new("github").connect_url("https://app/c");
        let text: serde_json::Value = serde_json::from_str(&request.refusal("timed out")).unwrap();
        assert_eq!(text["error"], AUTHORIZATION_REQUIRED);
        assert_eq!(text["integration"], "github");
        assert_eq!(text["connect_url"], "https://app/c");
        assert_eq!(text["detail"], "timed out");
    }

    #[test]
    fn a_principal_has_a_plain_wire_shape() {
        let principal = Principal::end_user("u-1");
        assert_eq!(principal.end_user_id.as_str(), "u-1");
        assert_eq!(
            serde_json::to_value(&principal).unwrap(),
            json!({"end_user_id": "u-1"})
        );
    }

    #[test]
    fn a_run_that_cannot_wait_refuses_at_once() {
        for waits in [0, 1, MAX_AUTHORIZATION_WAITS, u32::MAX] {
            assert_eq!(ask_step(waits, false), AskStep::Refuse);
        }
        assert_eq!(ask_step(0, true), AskStep::Wait);
        assert_eq!(ask_step(MAX_AUTHORIZATION_WAITS, true), AskStep::Refuse);
    }

    proptest! {
        #[test]
        fn a_call_runs_a_bounded_number_of_times(
            can_wait in any::<bool>(),
            ends in proptest::collection::vec(any_end(), 0..12),
        ) {
            let runs = runs(can_wait, &ends);
            prop_assert!(runs >= 1);
            prop_assert!(runs <= MAX_AUTHORIZATION_WAITS as usize + 1);
            if !can_wait {
                prop_assert_eq!(runs, 1);
            }
            // Each run after the first follows a `connected` answer.
            prop_assert!(ends.iter().take(runs - 1).all(|end| *end == WaitEnd::Connected));
        }

        #[test]
        fn a_name_round_trips(
            round in any::<u32>(),
            position in any::<usize>(),
            wait in any::<u32>(),
            call_id in ".*",
        ) {
            let name = authorization_signal(round, position, wait, &call_id);
            prop_assert_eq!(authorization_call_id(&name), Some(call_id.as_str()));
        }
    }
}
