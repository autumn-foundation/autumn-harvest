//! The failure of a built-in step.

use std::time::Duration;

use crate::failure::{ActivityFailure, IntoActivityErrorString};

/// The failure of a built-in step: a typed [`ActivityFailure`].
///
/// A permanent failure skips the remaining attempts. The step marks a failure
/// permanent when a new attempt cannot help, for example a bad input. It also
/// marks it permanent when the first attempt can already have had its effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepFailure(ActivityFailure);

impl StepFailure {
    /// A failure that the retry policy can retry.
    pub fn retryable(error_type: &str, message: impl Into<String>) -> Self {
        Self(ActivityFailure::retryable(error_type, message))
    }

    /// A failure that skips the remaining attempts.
    pub fn permanent(error_type: &str, message: impl Into<String>) -> Self {
        Self(ActivityFailure::non_retryable(error_type, message))
    }

    /// Attach a wait before the next attempt, for example from `Retry-After`.
    #[must_use]
    pub fn with_retry_after(self, wait: Duration) -> Self {
        Self(self.0.with_retry_after(wait))
    }

    /// Attach structured details.
    #[must_use]
    pub fn with_details(self, details: serde_json::Value) -> Self {
        Self(self.0.with_details(details))
    }

    /// The error type, for example `UnknownDatabase`.
    #[must_use]
    pub fn error_type(&self) -> &str {
        &self.0.error_type
    }

    /// Whether the failure skips the remaining attempts.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        self.0.non_retryable
    }

    /// The wait hint, if any.
    #[must_use]
    pub const fn retry_after(&self) -> Option<Duration> {
        self.0.retry_after
    }

    /// The failure text.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// The error payload of the activity handler.
    pub(crate) fn into_payload(self) -> String {
        self.0.into_error_payload()
    }
}

impl std::fmt::Display for StepFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for StepFailure {}
