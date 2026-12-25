//! Record only the messages that each model turn adds (issue #2264).
//!
//! Each model turn used to record the whole transcript in its activity
//! input, so a run's history grew with the square of its turn count. A turn
//! now records a [`PrefixRef`] and the messages after that prefix. The
//! model-turn activity rebuilds the window from a [`TranscriptStore`]. The
//! window that reaches the model is the same, so the response cache key and
//! provider prompt caching do not change.
//!
//! A store holds windows outside history. On a miss, such as on another
//! worker or after a restart, the turn fails with [`PREFIX_MISSING`] before
//! any model call. The workflow then sends the turn again in the full form.
//! So a store can lose any window, and the run stays correct.
//!
//! The digest of a window is a chain over its messages. The digest of a
//! longer window follows from a shorter one and the added messages, so the
//! workflow hashes each message once.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::error::AgentError;
use crate::message::{ChatMessage, ContentPart, SessionId};
use crate::model::BoxFuture;

/// The activity error type of a turn whose prefix the store does not hold.
pub const PREFIX_MISSING: &str = "TranscriptPrefixMissing";

/// The patch marker of the delta form. A run recorded before it sends the
/// full form.
pub(crate) const TRANSCRIPT_DELTA_PATCH: &str = "agent.transcript-delta";

/// The default byte bound of [`InMemoryTranscriptStore`]: 64 MiB.
pub const DEFAULT_STORE_BYTES: usize = 64 * 1024 * 1024;

/// The start of every digest chain.
const SEED: &[u8] = b"autumn-harvest.transcript.v1";

/// A reference to the first messages of a window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrefixRef {
    /// The chained digest of the prefix, in hex.
    pub digest: String,
    /// The number of messages in the prefix.
    pub len: u32,
}

/// The digest of `added` after the window whose digest is `prev`. `None`
/// starts a new chain.
#[must_use]
pub fn chain(prev: Option<&str>, added: &[ChatMessage]) -> String {
    let mut digest = prev.map_or_else(|| hex(&Sha256::digest(SEED)), str::to_owned);
    for message in added {
        // A message holds strings, numbers and maps only, so it encodes.
        let bytes = serde_json::to_vec(message).unwrap_or_default();
        let mut hasher = Sha256::new();
        hasher.update(digest.as_bytes());
        hasher.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
        hasher.update(&bytes);
        digest = hex(&hasher.finalize());
    }
    digest
}

/// The lowercase hex of `bytes`, two digits for each byte.
///
/// The prefix check of each turn calls this once for each message of the
/// window. A digit table costs much less than `write!` per byte. See
/// `docs/performance-transcript-hex.md`.
pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

/// The default number of windows that a durable store keeps for one run.
/// A later turn names the newest one. A retried turn names the one before.
pub const DEFAULT_KEEP_PER_RUN: u32 = 4;

/// The default age limit of a window in a durable store: 7 days.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_hours(7 * 24);

/// The run and the session of the turn that keeps a window.
///
/// An erase of the session deletes the window. A durable agent sets the
/// session of each turn to its agent id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WindowOwner<'a> {
    /// The run id of the turn.
    pub run: &'a str,
    /// The session of the turn, if it has one.
    pub session: Option<&'a SessionId>,
}

impl<'a> WindowOwner<'a> {
    /// The owner of a window of the run `run` in `session`.
    #[must_use]
    pub const fn new(run: &'a str, session: Option<&'a SessionId>) -> Self {
        Self { run, session }
    }
}

/// Where the model-turn activity keeps the windows that later turns name.
///
/// A store may drop any window at any time. A shared store lets a delta hit
/// on every worker. A read checks the digest of the window, so a changed
/// window is a miss.
///
/// A store holds transcript text outside history and outside the payload
/// codecs. The reset of a durable agent calls [`erase`](Self::erase) with
/// the agent id, so `harvest agents erase` reaches each window of the
/// agent. The crate ships [`InMemoryTranscriptStore`] and the durable
/// stores of [`stores`](crate::stores).
pub trait TranscriptStore: Send + Sync + std::fmt::Debug {
    /// The window with the digest `digest`, if the store holds it. A store
    /// that cannot read returns `None`, and the turn goes in the full form.
    fn get<'a>(&'a self, digest: &'a str) -> BoxFuture<'a, Option<Vec<ChatMessage>>>;

    /// Keep `window` under `digest` for `owner`. A store that cannot write
    /// keeps nothing, and a later turn misses.
    fn put<'a>(
        &'a self,
        owner: WindowOwner<'a>,
        digest: &'a str,
        window: &'a [ChatMessage],
    ) -> BoxFuture<'a, ()>;

    /// The number of windows that `session` keeps. The reset of a durable
    /// agent records it before the erase, so a retried erase keeps the
    /// count. The default returns `None`: the store cannot count.
    ///
    /// # Errors
    ///
    /// Returns an error when the store cannot read.
    fn count<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let _ = session;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Delete every window that `session` keeps, and count them.
    ///
    /// The default returns `None`: the store cannot erase by session, and
    /// the app must clear it itself. The erase report then shows no count.
    ///
    /// # Errors
    ///
    /// Returns an error when the store cannot delete.
    fn erase<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let _ = session;
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// An in-process [`TranscriptStore`] with a byte bound.
///
/// It drops the oldest window first. A restart empties it, so the next turn
/// of each run sends the full form once.
#[derive(Debug)]
pub struct InMemoryTranscriptStore {
    max_bytes: usize,
    inner: Mutex<Windows>,
}

/// One held window and the sessions that keep it.
#[derive(Debug)]
struct Held {
    window: Vec<ChatMessage>,
    size: usize,
    /// `None` stands for a turn with no session.
    owners: BTreeSet<Option<SessionId>>,
}

#[derive(Debug, Default)]
struct Windows {
    by_digest: HashMap<String, Held>,
    order: VecDeque<String>,
    bytes: usize,
}

impl Windows {
    fn remove(&mut self, digest: &str) {
        if let Some(held) = self.by_digest.remove(digest) {
            self.bytes -= held.size;
        }
    }
}

impl Default for InMemoryTranscriptStore {
    fn default() -> Self {
        Self::with_max_bytes(DEFAULT_STORE_BYTES)
    }
}

impl InMemoryTranscriptStore {
    /// A store that keeps at most `max_bytes` of encoded messages.
    #[must_use]
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Mutex::new(Windows::default()),
        }
    }

    fn windows(&self) -> std::sync::MutexGuard<'_, Windows> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn put_now(&self, owner: WindowOwner<'_>, digest: &str, window: &[ChatMessage]) {
        let size = usize::try_from(crate::bounds::json_len(&window)).unwrap_or(usize::MAX);
        if size > self.max_bytes {
            return;
        }
        let mut windows = self.windows();
        if let Some(held) = windows.by_digest.get_mut(digest) {
            held.owners.insert(owner.session.cloned());
            return;
        }
        while windows.bytes + size > self.max_bytes {
            let Some(oldest) = windows.order.pop_front() else {
                break;
            };
            windows.remove(&oldest);
        }
        windows.bytes += size;
        windows.order.push_back(digest.to_owned());
        windows.by_digest.insert(
            digest.to_owned(),
            Held {
                window: window.to_vec(),
                size,
                owners: BTreeSet::from([owner.session.cloned()]),
            },
        );
    }

    fn count_now(&self, session: &SessionId) -> u64 {
        let key = Some(session.clone());
        self.windows()
            .by_digest
            .values()
            .filter(|held| held.owners.contains(&key))
            .count() as u64
    }

    fn erase_now(&self, session: &SessionId) -> u64 {
        let mut windows = self.windows();
        let key = Some(session.clone());
        let mut erased = 0_u64;
        let mut orphans = Vec::new();
        for (digest, held) in &mut windows.by_digest {
            if held.owners.remove(&key) {
                erased += 1;
                if held.owners.is_empty() {
                    orphans.push(digest.clone());
                }
            }
        }
        for digest in &orphans {
            windows.remove(digest);
        }
        let orphans: BTreeSet<String> = orphans.into_iter().collect();
        windows.order.retain(|digest| !orphans.contains(digest));
        erased
    }
}

impl TranscriptStore for InMemoryTranscriptStore {
    fn get<'a>(&'a self, digest: &'a str) -> BoxFuture<'a, Option<Vec<ChatMessage>>> {
        let window = self
            .windows()
            .by_digest
            .get(digest)
            .map(|held| held.window.clone());
        Box::pin(std::future::ready(window))
    }

    fn put<'a>(
        &'a self,
        owner: WindowOwner<'a>,
        digest: &'a str,
        window: &'a [ChatMessage],
    ) -> BoxFuture<'a, ()> {
        self.put_now(owner, digest, window);
        Box::pin(std::future::ready(()))
    }

    fn count<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let held = self.count_now(session);
        Box::pin(std::future::ready(Ok(Some(held))))
    }

    fn erase<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let erased = self.erase_now(session);
        Box::pin(std::future::ready(Ok(Some(erased))))
    }
}

/// The last window that a run sent, so the next turn can name it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Sent {
    /// The chained digest of the window.
    pub digest: String,
    /// The number of messages in the window.
    pub len: usize,
}

impl Sent {
    /// The sent window of `window`.
    #[must_use]
    pub fn of(window: &[ChatMessage]) -> Self {
        Self {
            digest: chain(None, window),
            len: window.len(),
        }
    }

    /// Whether `window` still starts with this sent window. It hashes the
    /// prefix, so call it once per segment, not once per turn.
    #[must_use]
    pub fn is_prefix_of(&self, window: &[ChatMessage]) -> bool {
        window.len() >= self.len && chain(None, &window[..self.len]) == self.digest
    }

    /// [`is_prefix_of`](Self::is_prefix_of) with the messages in `kept`, when
    /// they are the window of this digest. The answer is the same.
    ///
    /// A replay of a durable agent checks each past segment. A compare costs
    /// much less than a hash of the whole prefix. See
    /// `docs/performance-agent-sqlite-drive.md`.
    #[must_use]
    pub(crate) fn is_prefix_of_with(
        &self,
        kept: Option<&KeptWindow>,
        window: &[ChatMessage],
    ) -> bool {
        kept.filter(|kept| kept.sent == *self).map_or_else(
            || self.is_prefix_of(window),
            |kept| {
                window
                    .get(..self.len)
                    .is_some_and(|prefix| same_messages(&kept.messages, prefix))
            },
        )
    }

    /// The sent window after the turn that sent `window`. Within a segment
    /// a window only grows, so this hashes the added messages only.
    #[must_use]
    pub fn after(&self, window: &[ChatMessage]) -> Self {
        Self {
            digest: chain(Some(&self.digest), &window[self.len..]),
            len: window.len(),
        }
    }
}

/// The messages of the last sent window, in memory only.
///
/// It is a cache. History, the state and each request hold the digest of
/// [`Sent`] alone, so a loss of this value costs one hash of the window.
pub(crate) struct KeptWindow {
    /// The digest of `messages`.
    sent: Sent,
    messages: Vec<ChatMessage>,
}

impl KeptWindow {
    /// Keep `messages`, whose digest is `sent`.
    ///
    /// The entity loop copies the state for each op, and the `Arc` makes that
    /// copy cheap. It also adds only a pointer to each frame that holds the
    /// state (issue #2752).
    pub(crate) fn new(sent: &Sent, messages: Vec<ChatMessage>) -> Arc<Self> {
        Arc::new(Self {
            sent: sent.clone(),
            messages,
        })
    }

    /// Whether this is `messages` under the digest `sent`.
    #[cfg(test)]
    pub(crate) fn holds(&self, sent: &Sent, messages: &[ChatMessage]) -> bool {
        self.sent == *sent && self.messages == messages
    }
}

/// The state prints its transcript, so this leaves out the messages.
impl std::fmt::Debug for KeptWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptWindow")
            .field("sent", &self.sent)
            .finish_non_exhaustive()
    }
}

/// Two states with a different cache are the same state.
impl PartialEq for KeptWindow {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// Whether `a` and `b` encode to the same JSON, and so to the same digest.
fn same_messages(a: &[ChatMessage], b: &[ChatMessage]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            a.role == b.role
                && a.content.len() == b.content.len()
                && a.content
                    .iter()
                    .zip(&b.content)
                    .all(|(a, b)| same_part(a, b))
        })
}

fn same_part(a: &ContentPart, b: &ContentPart) -> bool {
    match (a, b) {
        (
            ContentPart::ToolCall {
                id,
                name,
                arguments,
            },
            ContentPart::ToolCall {
                id: other_id,
                name: other_name,
                arguments: other_arguments,
            },
        ) => id == other_id && name == other_name && same_json(arguments, other_arguments),
        _ => a == b,
    }
}

/// Whether `a` and `b` have the same JSON text. `==` is not enough: it
/// reads `0.0` and `-0.0` as equal, and their texts differ.
fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            a == b && (!a.is_f64() || a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_json(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((key, a), (other, b))| key == other && same_json(a, b))
        }
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use serde_json::json;

    use super::*;
    use crate::message::ChatRole;

    fn messages(n: usize) -> Vec<ChatMessage> {
        (0..n)
            .map(|i| ChatMessage::text(ChatRole::User, format!("message {i}")))
            .collect()
    }

    #[test]
    fn the_chain_composes() {
        let all = messages(5);
        let head = chain(None, &all[..2]);
        assert_eq!(chain(Some(&head), &all[2..]), chain(None, &all));
        assert_ne!(chain(None, &all[..4]), chain(None, &all));
    }

    #[test]
    fn hex_writes_two_lowercase_digits_for_each_byte() {
        let all: Vec<u8> = (0..=u8::MAX).collect();
        let mut expected = String::new();
        for byte in &all {
            use std::fmt::Write as _;
            write!(expected, "{byte:02x}").unwrap();
        }
        assert_eq!(hex(&all), expected);
        assert_eq!(hex(&[]), "");
    }

    #[test]
    fn a_recorded_digest_stays_the_same() {
        // A recorded `PrefixRef` names a window by this digest.
        assert_eq!(
            chain(None, &[]),
            "7cb32c0eb1ac47fc650509d735305abf309539bf9289b3479810091bfda1f21c"
        );
        assert_eq!(
            chain(None, &messages(2)),
            "7c5369088d2ed8ebdec0c12b3512f86cb89a097d27e56483d71e415fdec20fdd"
        );
    }

    #[test]
    fn a_sent_window_follows_the_growth_of_a_segment() {
        let all = messages(6);
        let sent = Sent::of(&all[..3]);
        assert!(sent.is_prefix_of(&all));
        assert_eq!(sent.after(&all), Sent::of(&all));
        let mut changed = all.clone();
        changed[1] = ChatMessage::text(ChatRole::User, "edited");
        assert!(
            !sent.is_prefix_of(&changed),
            "an edited prefix is not a prefix"
        );
        assert!(
            !Sent::of(&all).is_prefix_of(&all[..2]),
            "a shorter window is not"
        );
    }

    /// One message with the tool call arguments `arguments`.
    fn call(arguments: Value) -> ChatMessage {
        ChatMessage {
            role: ChatRole::Assistant,
            content: vec![
                ContentPart::Text("I look.".to_owned()),
                ContentPart::ToolCall {
                    id: "c1".to_owned(),
                    name: "lookup".to_owned(),
                    arguments,
                },
            ],
        }
    }

    /// One message with the tool result `content` for the call `id`.
    fn result(id: &str, content: &str) -> ChatMessage {
        ChatMessage {
            role: ChatRole::Tool,
            content: vec![ContentPart::ToolResult {
                tool_call_id: id.to_owned(),
                content: content.to_owned(),
            }],
        }
    }

    #[test]
    fn a_compare_with_the_kept_window_gives_the_answer_of_the_hash() {
        let mut variants: Vec<ChatMessage> = [
            json!({"a": 1}),
            json!({"a": 1.0}),
            json!({"a": 0.0}),
            json!({"a": -0.0}),
            json!({"a": -1}),
            json!({"a": 1, "b": [true, null, "x"]}),
            json!({"a": 1, "b": [true, null, "y"]}),
            json!({"a": 1, "b": [true, null]}),
            json!({"b": 1}),
            json!({}),
            json!([]),
            json!(null),
        ]
        .into_iter()
        .map(call)
        .collect();
        variants.extend([
            result("c1", "found"),
            result("c1", "lost"),
            result("c2", "found"),
            ChatMessage::text(ChatRole::User, "I look."),
            ChatMessage::text(ChatRole::Assistant, "I look."),
            ChatMessage {
                role: ChatRole::User,
                content: Vec::new(),
            },
        ]);
        let window = |middle: &ChatMessage| {
            let mut all = messages(3);
            all[1] = middle.clone();
            all
        };
        for (i, sent_message) in variants.iter().enumerate() {
            let sent_window = window(sent_message);
            let sent = Sent::of(&sent_window);
            let kept = KeptWindow::new(&sent, sent_window);
            for (j, message) in variants.iter().enumerate() {
                let mut grown = window(message);
                grown.push(ChatMessage::text(ChatRole::User, "next"));
                let context = format!("{sent_message:?} and {message:?}");
                assert_eq!(sent.is_prefix_of(&grown), i == j, "{context}");
                assert_eq!(
                    sent.is_prefix_of_with(Some(&kept), &grown),
                    i == j,
                    "{context}"
                );
            }
            assert!(
                !sent.is_prefix_of_with(Some(&kept), &messages(2)),
                "a shorter window is not"
            );
        }
    }

    #[test]
    fn a_kept_window_of_another_digest_is_not_read() {
        let all = messages(4);
        let stale = KeptWindow::new(&Sent::of(&all[..2]), all[..2].to_vec());
        let sent = Sent::of(&all[..3]);
        assert!(sent.is_prefix_of_with(Some(&stale), &all));
        assert!(sent.is_prefix_of_with(None, &all));
        assert!(!sent.is_prefix_of_with(Some(&stale), &all[1..]));
    }

    #[tokio::test]
    async fn a_window_over_the_bound_is_not_kept() {
        let store = InMemoryTranscriptStore::with_max_bytes(10);
        store
            .put(WindowOwner::new("r", None), "big", &messages(3))
            .await;
        assert!(store.get("big").await.is_none());
    }

    #[tokio::test]
    async fn an_erase_removes_only_the_windows_of_its_session() {
        let store = InMemoryTranscriptStore::default();
        let (gone, kept) = (SessionId::new("a/1"), SessionId::new("a/2"));
        let window = messages(2);
        store
            .put(WindowOwner::new("r1", Some(&gone)), "own", &window)
            .await;
        store
            .put(WindowOwner::new("r1", Some(&gone)), "shared", &window)
            .await;
        store
            .put(WindowOwner::new("r2", Some(&kept)), "shared", &window)
            .await;
        assert_eq!(store.count(&gone).await.unwrap(), Some(2));
        assert_eq!(store.erase(&gone).await.unwrap(), Some(2));
        assert_eq!(store.count(&gone).await.unwrap(), Some(0));
        assert!(store.get("own").await.is_none());
        assert_eq!(store.get("shared").await, Some(window));
        assert_eq!(store.erase(&gone).await.unwrap(), Some(0));
        assert_eq!(store.erase(&kept).await.unwrap(), Some(1));
        assert!(store.get("shared").await.is_none(), "no session holds it");
    }

    #[tokio::test]
    async fn an_erase_frees_the_bytes_of_the_window() {
        let window = messages(2);
        let size = usize::try_from(crate::bounds::json_len(&window)).unwrap_or(usize::MAX);
        let store = InMemoryTranscriptStore::with_max_bytes(size);
        let session = SessionId::new("a/1");
        store
            .put(WindowOwner::new("r", Some(&session)), "one", &window)
            .await;
        store.erase(&session).await.unwrap();
        store.put(WindowOwner::new("r", None), "two", &window).await;
        assert_eq!(store.windows().bytes, size, "the erase freed its bytes");
        assert_eq!(
            store.windows().order.len(),
            1,
            "the erase dropped its digest"
        );
    }
}
