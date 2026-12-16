//! The error type of models and tools.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::authorization::AuthorizationRequest;

/// The category of an [`AgentError`].
///
/// The loop reads the category of a model failure to decide on a retry. See
/// [`ErrorKind::is_retryable`].
///
/// It serialises in `snake_case`, so a durable store can keep a failed
/// edit with its category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorKind {
    /// The model or tool configuration is not valid.
    Config,
    /// The provider refused the credentials.
    Authentication,
    /// The provider limited the request rate.
    RateLimited,
    /// The provider refused the request. A retry cannot fix it.
    Provider,
    /// The transport failed before an answer arrived.
    Transport,
    /// The provider answered with a timeout, a server error, or an overload.
    /// A retry can succeed.
    Unavailable,
    /// A tool failed. The call may have acted before it failed.
    Tool,
    /// The tool checked its input before it acted, and refused it. Nothing
    /// changed (issue #3012).
    ///
    /// A retry of the same input gets the same refusal, so the kind is not
    /// retryable. A built-in returns it for an argument error. An older
    /// build reads a stored `refused` as `Tool`.
    Refused,
    /// The request was too large for the provider.
    Budget,
    /// An answer could not be decoded.
    Decode,
    /// The tool needs the end user to connect an account first (issue
    /// #2954). The error holds an
    /// [`AuthorizationRequest`](crate::AuthorizationRequest).
    AuthorizationRequired,
}

impl ErrorKind {
    /// Can a retry of the same request succeed?
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimited | Self::Transport | Self::Unavailable
        )
    }
}

/// A model or tool failure: a category and a message.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("[{kind:?}] {message}")]
pub struct AgentError {
    kind: ErrorKind,
    message: String,
    authorization: Option<Box<AuthorizationRequest>>,
    /// The adapter of an imported MCP tool refused the call before it sent
    /// anything (issue #3060). Only crate code sets it, so it is sealed.
    not_sent: bool,
}

impl AgentError {
    /// An error with this category and message.
    #[must_use]
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            authorization: None,
            not_sent: false,
        }
    }

    /// An [`ErrorKind::Refused`] error: the tool checked its input before it
    /// acted, and changed nothing (issue #3012).
    ///
    /// Return it only when the call made no change. A tool that may have
    /// acted returns a [`ErrorKind::Tool`] error.
    #[must_use]
    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Refused, message)
    }

    /// A tool error that asks the end user to connect an account (issue
    /// #2954).
    ///
    /// The loop parks the call until the user answers. The answer
    /// `connected` runs the call again, with the same idempotency key. See
    /// [`authorization`](crate::authorization).
    #[must_use]
    pub fn authorization_required(request: AuthorizationRequest) -> Self {
        Self {
            kind: ErrorKind::AuthorizationRequired,
            message: format!("authorization required for {:?}", request.integration),
            authorization: Some(Box::new(request)),
            not_sent: false,
        }
    }

    /// The error marked as a refusal that the adapter of an imported MCP tool
    /// made before the send (issue #3060).
    ///
    /// The harness trusts such a refusal as basis 4, because nothing reached
    /// the server. Only crate code can set the mark.
    #[must_use]
    pub(crate) const fn not_sent(mut self) -> Self {
        self.not_sent = true;
        self
    }

    /// Whether the adapter of an imported MCP tool refused the call before
    /// the send (issue #3060).
    #[must_use]
    pub(crate) const fn was_not_sent(&self) -> bool {
        self.not_sent
    }

    /// The request of an [`ErrorKind::AuthorizationRequired`] error.
    #[must_use]
    pub fn authorization(&self) -> Option<&AuthorizationRequest> {
        self.authorization.as_deref()
    }

    /// The category.
    #[must_use]
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The message, without the category.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_transient_kinds_are_retryable() {
        for kind in [
            ErrorKind::RateLimited,
            ErrorKind::Transport,
            ErrorKind::Unavailable,
        ] {
            assert!(kind.is_retryable(), "{kind:?}");
        }
        for kind in [
            ErrorKind::Config,
            ErrorKind::Authentication,
            ErrorKind::Provider,
            ErrorKind::Tool,
            ErrorKind::Refused,
            ErrorKind::Budget,
            ErrorKind::Decode,
            ErrorKind::AuthorizationRequired,
        ] {
            assert!(!kind.is_retryable(), "{kind:?}");
        }
    }

    #[test]
    fn refused_is_not_retryable() {
        assert!(!ErrorKind::Refused.is_retryable());
        let err = AgentError::refused("give `old`");
        assert_eq!(err.kind(), ErrorKind::Refused);
        assert_eq!(err.message(), "give `old`");
        assert!(err.authorization().is_none());
        assert_eq!(
            serde_json::to_value(ErrorKind::Refused).ok(),
            Some(serde_json::json!("refused"))
        );
    }

    #[test]
    fn display_names_the_kind_and_message() {
        let err = AgentError::new(ErrorKind::Tool, "boom");
        assert_eq!(err.to_string(), "[Tool] boom");
        assert_eq!(err.message(), "boom");
        assert_eq!(err.kind(), ErrorKind::Tool);
        assert!(err.authorization().is_none());
    }

    #[test]
    fn an_authorization_error_holds_its_request() {
        let request = AuthorizationRequest::new("github");
        let err = AgentError::authorization_required(request.clone());
        assert_eq!(err.kind(), ErrorKind::AuthorizationRequired);
        assert_eq!(err.authorization(), Some(&request));
        assert!(err.message().contains("github"));
    }
}
