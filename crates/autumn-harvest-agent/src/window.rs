//! The transcript of a run, with the size of its JSON text.
//!
//! The loop measures each request against the request cap. To encode the
//! whole transcript for each measure makes a run of N rounds O(N²). A
//! [`Window`] measures each message once, when the message joins it.

use std::ops::Deref;

use crate::bounds::json_len;
use crate::message::ChatMessage;

/// The size of an empty JSON array: the two brackets.
const BRACKETS: u64 = 2;

/// The messages of a run and the sum of their JSON sizes.
///
/// The sum stays correct because no method changes a message in place. The
/// type gives shared access to its messages only. A caller that must change
/// a message builds a new window from a list.
#[derive(Debug, Clone, Default)]
pub struct Window {
    messages: Vec<ChatMessage>,
    /// The sum of the JSON size of each message, with no commas.
    sum: u64,
}

impl Window {
    /// An empty window with room for `messages` messages.
    pub fn with_capacity(messages: usize) -> Self {
        Self {
            messages: Vec::with_capacity(messages),
            sum: 0,
        }
    }

    /// Add one message to the end.
    pub fn push(&mut self, message: ChatMessage) {
        self.sum = self.sum.saturating_add(json_len(&message));
        self.messages.push(message);
    }

    /// Move each message of `other` to the end. It measures no message again.
    pub fn append(&mut self, mut other: Self) {
        self.sum = self.sum.saturating_add(other.sum);
        self.messages.append(&mut other.messages);
    }

    /// The first `len` messages. It moves them and copies none.
    #[must_use]
    pub fn into_prefix(self, len: usize) -> Vec<ChatMessage> {
        let mut messages = self.messages;
        messages.truncate(len);
        messages
    }

    /// The size of the messages as one JSON array. It equals [`json_len`] of
    /// the list.
    pub const fn json_len(&self) -> u64 {
        array_len(self.sum, self.messages.len())
    }

    /// The size of the JSON array after a [`push`](Self::push) of `message`.
    pub fn json_len_with(&self, message: &ChatMessage) -> u64 {
        array_len(
            self.sum.saturating_add(json_len(message)),
            self.messages.len() + 1,
        )
    }
}

/// The size of a JSON array of `len` items whose sizes add up to `sum`. One
/// comma stands between two items.
const fn array_len(sum: u64, len: usize) -> u64 {
    (len as u64)
        .saturating_sub(1)
        .saturating_add(sum)
        .saturating_add(BRACKETS)
}

/// The size of a request whose message list has `messages` bytes of JSON.
/// `rest` is the size of the same request with an empty list.
pub const fn request_len(rest: u64, messages: u64) -> u64 {
    rest.saturating_sub(BRACKETS).saturating_add(messages)
}

impl Deref for Window {
    type Target = [ChatMessage];

    fn deref(&self) -> &[ChatMessage] {
        &self.messages
    }
}

impl Extend<ChatMessage> for Window {
    fn extend<I: IntoIterator<Item = ChatMessage>>(&mut self, messages: I) {
        for message in messages {
            self.push(message);
        }
    }
}

impl From<Vec<ChatMessage>> for Window {
    fn from(messages: Vec<ChatMessage>) -> Self {
        let sum = messages
            .iter()
            .fold(0, |sum: u64, message| sum.saturating_add(json_len(message)));
        Self { messages, sum }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::message::{ChatRole, ContentPart};
    use proptest::prelude::*;

    /// The size that the loop measured before: the encoded list.
    fn encoded(messages: &[ChatMessage]) -> u64 {
        serde_json::to_vec(messages).unwrap().len() as u64
    }

    fn part() -> impl Strategy<Value = ContentPart> {
        // `any::<String>` makes quotes, control characters and wide text.
        prop_oneof![
            any::<String>().prop_map(ContentPart::Text),
            (any::<String>(), any::<String>(), any::<f64>()).prop_map(|(id, key, number)| {
                ContentPart::ToolCall {
                    id,
                    name: "tool".to_owned(),
                    arguments: serde_json::json!({ key: [number, null, true] }),
                }
            }),
            (any::<String>(), any::<String>()).prop_map(|(tool_call_id, content)| {
                ContentPart::ToolResult {
                    tool_call_id,
                    content,
                }
            }),
        ]
    }

    fn message() -> impl Strategy<Value = ChatMessage> {
        let role = prop_oneof![
            Just(ChatRole::System),
            Just(ChatRole::User),
            Just(ChatRole::Assistant),
            Just(ChatRole::Tool),
        ];
        (role, prop::collection::vec(part(), 0..4))
            .prop_map(|(role, content)| ChatMessage { role, content })
    }

    #[test]
    fn an_empty_window_is_two_brackets() {
        assert_eq!(Window::default().json_len(), encoded(&[]));
        assert_eq!(Window::default().json_len(), 2);
    }

    proptest! {
        #[test]
        fn the_size_equals_the_encoded_size(
            first in prop::collection::vec(message(), 0..5),
            second in prop::collection::vec(message(), 0..5),
            last in message(),
        ) {
            let mut window = Window::from(first.clone());
            prop_assert_eq!(window.json_len(), encoded(&first));

            let mut pushed = Window::with_capacity(second.len());
            pushed.extend(second.iter().cloned());
            prop_assert_eq!(pushed.json_len(), encoded(&second));

            window.append(pushed);
            let mut all = first;
            all.extend(second);
            prop_assert_eq!(&window[..], &all[..]);
            prop_assert_eq!(window.json_len(), encoded(&all));

            all.push(last.clone());
            prop_assert_eq!(window.json_len_with(&last), encoded(&all));
            window.push(last);
            prop_assert_eq!(window.json_len(), encoded(&all));
        }
    }
}
