//! The typed failure of one sandboxed invocation.
//!
//! Each failure has a [`WasmFailureKind`]. The kind gives a stable error-type
//! name and a retry class. The engine maps a failure onto its own
//! `ActivityFailure` with the same name and the same class. Another embedder
//! maps it onto its own error type.

use std::fmt;

/// Error-type name of [`WasmFailureKind::SandboxDenied`].
pub const ERROR_TYPE_SANDBOX_DENIED: &str = WasmFailureKind::SandboxDenied.error_type();
/// Error-type name of [`WasmFailureKind::ResourceExhausted`].
pub const ERROR_TYPE_RESOURCE_EXHAUSTED: &str = WasmFailureKind::ResourceExhausted.error_type();
/// Error-type name of [`WasmFailureKind::WasmTrap`].
pub const ERROR_TYPE_WASM_TRAP: &str = WasmFailureKind::WasmTrap.error_type();
/// Error-type name of [`WasmFailureKind::WasmOutputTooLarge`].
pub const ERROR_TYPE_WASM_OUTPUT_TOO_LARGE: &str = WasmFailureKind::WasmOutputTooLarge.error_type();
/// Error-type name of [`WasmFailureKind::WasmJournalDivergence`].
pub const ERROR_TYPE_WASM_JOURNAL_DIVERGENCE: &str =
    WasmFailureKind::WasmJournalDivergence.error_type();
/// Error-type name of [`WasmFailureKind::HostCallFailed`].
pub const ERROR_TYPE_HOST_CALL_FAILED: &str = WasmFailureKind::HostCallFailed.error_type();

/// The class of a [`WasmFailure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WasmFailureKind {
    /// The guest imports a host function that the caller did not grant.
    ///
    /// **Non-retryable**: a retry cannot grant a denied capability.
    SandboxDenied,
    /// The guest spent its CPU fuel, its memory ceiling or its wall-clock
    /// budget, or a cancellation stopped it.
    ///
    /// **Retryable**: a larger budget or a less loaded host can succeed.
    ResourceExhausted,
    /// The guest trapped, broke the ABI or returned output that is not JSON.
    ///
    /// **Retryable**, like the legacy `Err(String)` class of the engine.
    WasmTrap,
    /// The guest returned more than [`crate::WASM_MAX_OUTPUT_BYTES`].
    ///
    /// **Non-retryable**: the guest returns the same size on each attempt.
    WasmOutputTooLarge,
    /// A host-call journal does not match its re-run, or is malformed.
    ///
    /// **Non-retryable**: the same journal diverges the same way each time.
    WasmJournalDivergence,
    /// A granted host-call handler reported a transient failure.
    ///
    /// **Retryable**: the next attempt replays the journal and calls the
    /// handler again.
    HostCallFailed,
}

impl WasmFailureKind {
    /// The stable error-type name. The engine uses the same names.
    #[must_use]
    pub const fn error_type(self) -> &'static str {
        match self {
            Self::SandboxDenied => "SandboxDenied",
            Self::ResourceExhausted => "ResourceExhausted",
            Self::WasmTrap => "WasmTrap",
            Self::WasmOutputTooLarge => "WasmOutputTooLarge",
            Self::WasmJournalDivergence => "WasmJournalDivergence",
            Self::HostCallFailed => "HostCallFailed",
        }
    }

    /// Whether another attempt can succeed.
    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(
            self,
            Self::ResourceExhausted | Self::WasmTrap | Self::HostCallFailed
        )
    }
}

/// The failure of one sandboxed invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WasmFailure {
    /// The class of the failure.
    pub kind: WasmFailureKind,
    /// A message for an operator. It never holds guest memory.
    pub message: String,
}

impl WasmFailure {
    /// A failure of `kind` with `message`.
    #[must_use]
    pub fn new(kind: WasmFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// See [`WasmFailureKind::SandboxDenied`].
    #[must_use]
    pub fn sandbox_denied(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::SandboxDenied, message)
    }

    /// See [`WasmFailureKind::ResourceExhausted`].
    #[must_use]
    pub fn resource_exhausted(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::ResourceExhausted, message)
    }

    /// See [`WasmFailureKind::WasmTrap`].
    #[must_use]
    pub fn wasm_trap(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::WasmTrap, message)
    }

    /// See [`WasmFailureKind::WasmOutputTooLarge`].
    #[must_use]
    pub fn wasm_output_too_large(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::WasmOutputTooLarge, message)
    }

    /// See [`WasmFailureKind::WasmJournalDivergence`].
    #[must_use]
    pub fn wasm_journal_divergence(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::WasmJournalDivergence, message)
    }

    /// See [`WasmFailureKind::HostCallFailed`].
    #[must_use]
    pub fn host_call_failed(message: impl Into<String>) -> Self {
        Self::new(WasmFailureKind::HostCallFailed, message)
    }

    /// The stable error-type name of the kind.
    #[must_use]
    pub const fn error_type(&self) -> &'static str {
        self.kind.error_type()
    }

    /// Whether the failure is final.
    #[must_use]
    pub const fn non_retryable(&self) -> bool {
        !self.kind.retryable()
    }
}

impl fmt::Display for WasmFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind.error_type(), self.message)
    }
}

impl std::error::Error for WasmFailure {}

/// The text of a panic payload.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_has_its_engine_name_and_class() {
        let cases = [
            (WasmFailureKind::SandboxDenied, "SandboxDenied", false),
            (
                WasmFailureKind::ResourceExhausted,
                "ResourceExhausted",
                true,
            ),
            (WasmFailureKind::WasmTrap, "WasmTrap", true),
            (
                WasmFailureKind::WasmOutputTooLarge,
                "WasmOutputTooLarge",
                false,
            ),
            (
                WasmFailureKind::WasmJournalDivergence,
                "WasmJournalDivergence",
                false,
            ),
            (WasmFailureKind::HostCallFailed, "HostCallFailed", true),
        ];
        for (kind, name, retryable) in cases {
            assert_eq!(kind.error_type(), name);
            assert_eq!(kind.retryable(), retryable, "{name}");
            let failure = WasmFailure::new(kind, "m");
            assert_eq!(failure.non_retryable(), !retryable);
            assert_eq!(failure.to_string(), format!("{name}: m"));
        }
    }

    #[test]
    fn panic_message_reads_str_and_string_payloads() {
        let a: Box<dyn std::any::Any + Send> = Box::new("a");
        let b: Box<dyn std::any::Any + Send> = Box::new(String::from("b"));
        let c: Box<dyn std::any::Any + Send> = Box::new(7_u8);
        assert_eq!(panic_message(a.as_ref()), "a");
        assert_eq!(panic_message(b.as_ref()), "b");
        assert_eq!(panic_message(c.as_ref()), "unknown panic");
    }
}
