//! The input of an activity call, ready or still to build.

use serde_json::Value;

/// The input of an activity call.
///
/// A replayed call matches its recorded event by name and never reads the
/// input. A caller whose input is expensive to build passes
/// [`Deferred`](Self::Deferred), so a replayed call does not build it.
pub enum ActivityInput<F = fn() -> Value> {
    /// The input value.
    Ready(Value),
    /// Builds the input when the call needs it.
    Deferred(F),
}

impl ActivityInput {
    /// An input that the caller already holds.
    pub const fn ready(input: Value) -> Self {
        Self::Ready(input)
    }
}

impl<F: FnOnce() -> Value> ActivityInput<F> {
    /// The input value. Builds it if it is not ready.
    pub fn into_value(self) -> Value {
        match self {
            Self::Ready(input) => input,
            Self::Deferred(build) => build(),
        }
    }
}
