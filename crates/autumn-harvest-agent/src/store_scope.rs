//! Store namespaces for one harness that serves many tenants.
//!
//! The harness keys its stores by agent id and session, with no tenant. An
//! app can run one harness on a Harvest per tenant. Two tenants with the
//! same agent id then read and write the same memory. A [`StoreScope`]
//! names the namespace of the calling run. [`AgentHarness::scope_stores`]
//! puts that namespace in front of each key of the memory, episode,
//! transcript, workspace and response cache stores.
//!
//! The wrappers change only the store keys. The history of a run holds the
//! unscoped keys, so a replay reads the same events with or without a
//! scope.
//!
//! [`AgentHarness::scope_stores`]: crate::AgentHarness::scope_stores

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::episode::{Appended, Cleared, Episode, EpisodeLog, EpisodeStore, PassMark};
use crate::error::AgentError;
use crate::memory::{
    EditKey, Guarded, MemoryBlock, MemoryOp, MemoryScope, MemoryStore, MemoryUndo, MemoryUndone,
    Tracked, WriteGuard,
};
use crate::message::{ChatMessage, SessionId};
use crate::model::BoxFuture;
use crate::response_cache::{CacheIndex, CacheKey};
use crate::transcript::{TranscriptStore, WindowOwner};
use crate::workspace::WorkspaceBlobs;

/// The store namespace of the calling run.
///
/// The harness asks for it on each store call, on the task of that call.
/// So an implementation can read a task-local value, such as the tenant of
/// the driver that runs the activity.
pub trait StoreScope: Send + Sync + std::fmt::Debug {
    /// The namespace of the calling run. `None` keeps each key as it is.
    ///
    /// A namespace must not hold a `/`. The wrappers join it to a key with
    /// a `/`, so a `/` in a namespace can make two keys equal.
    ///
    /// # Errors
    ///
    /// An error refuses the store call. Return one when the caller has no
    /// namespace, so a call never falls back to the data of another tenant.
    fn namespace(&self) -> Result<Option<String>, AgentError>;
}

/// `key` in `namespace`. No namespace keeps the key as it is.
fn scoped(namespace: Option<&str>, key: &str) -> String {
    namespace.map_or_else(|| key.to_owned(), |namespace| format!("{namespace}/{key}"))
}

/// The key of `key` in the namespace of the caller.
fn scoped_key(scope: &dyn StoreScope, key: &str) -> Result<String, AgentError> {
    Ok(scoped(scope.namespace()?.as_deref(), key))
}

/// A memory scope in the namespace of the caller.
fn memory_scope(scope: &dyn StoreScope, memory: &MemoryScope) -> Result<MemoryScope, AgentError> {
    scoped_key(scope, memory.as_str()).map(MemoryScope::new)
}

/// A memory store whose scopes are in the namespace of the caller.
#[derive(Debug)]
pub(crate) struct ScopedMemory {
    pub(crate) inner: Arc<dyn MemoryStore>,
    pub(crate) scope: Arc<dyn StoreScope>,
}

impl MemoryStore for ScopedMemory {
    fn load<'a>(
        &'a self,
        scope: &'a MemoryScope,
    ) -> BoxFuture<'a, Result<Vec<MemoryBlock>, AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.load(&key?).await })
    }

    fn apply<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
    ) -> BoxFuture<'a, Result<MemoryBlock, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.apply(&scoped?, op, key).await })
    }

    fn clear<'a>(&'a self, scope: &'a MemoryScope) -> BoxFuture<'a, Result<(), AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.clear(&key?).await })
    }

    fn ensure_block<'a>(
        &'a self,
        scope: &'a MemoryScope,
        block: MemoryBlock,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.ensure_block(&key?, block).await })
    }

    fn apply_labelled<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
        labels: &'a BTreeSet<String>,
    ) -> BoxFuture<'a, Result<MemoryBlock, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.apply_labelled(&scoped?, op, key, labels).await })
    }

    fn generation<'a>(
        &'a self,
        scope: &'a MemoryScope,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.generation(&key?).await })
    }

    fn apply_guarded<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
        labels: &'a BTreeSet<String>,
        guard: WriteGuard<'a>,
    ) -> BoxFuture<'a, Result<Guarded, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move {
            self.inner
                .apply_guarded(&scoped?, op, key, labels, guard)
                .await
        })
    }

    fn compensates(&self) -> bool {
        self.inner.compensates()
    }

    fn apply_tracked<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
        labels: &'a BTreeSet<String>,
    ) -> BoxFuture<'a, Result<Tracked, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.apply_tracked(&scoped?, op, key, labels).await })
    }

    fn undo_edit<'a>(
        &'a self,
        scope: &'a MemoryScope,
        undo: &'a MemoryUndo,
        writer: &'a EditKey,
        key: &'a EditKey,
    ) -> BoxFuture<'a, Result<MemoryUndone, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.undo_edit(&scoped?, undo, writer, key).await })
    }
}

/// An episode store whose scopes are in the namespace of the caller.
#[derive(Debug)]
pub(crate) struct ScopedEpisodes {
    pub(crate) inner: Arc<dyn EpisodeStore>,
    pub(crate) scope: Arc<dyn StoreScope>,
}

impl EpisodeStore for ScopedEpisodes {
    fn load<'a>(&'a self, scope: &'a MemoryScope) -> BoxFuture<'a, Result<EpisodeLog, AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.load(&key?).await })
    }

    fn append<'a>(
        &'a self,
        scope: &'a MemoryScope,
        key: &'a EditKey,
        episode: Episode,
        max_episodes: u32,
    ) -> BoxFuture<'a, Result<Appended, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move {
            self.inner
                .append(&scoped?, key, episode, max_episodes)
                .await
        })
    }

    fn mark<'a>(
        &'a self,
        scope: &'a MemoryScope,
        mark: PassMark,
    ) -> BoxFuture<'a, Result<bool, AgentError>> {
        let key = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.mark(&key?, mark).await })
    }

    fn clear<'a>(
        &'a self,
        scope: &'a MemoryScope,
        key: &'a EditKey,
    ) -> BoxFuture<'a, Result<Cleared, AgentError>> {
        let scoped = memory_scope(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.clear(&scoped?, key).await })
    }
}

/// A transcript store whose digests and sessions are in the namespace of
/// the caller.
///
/// The harness checks a window against its unscoped digest. So only the
/// store key changes.
#[derive(Debug)]
pub(crate) struct ScopedTranscripts {
    pub(crate) inner: Arc<dyn TranscriptStore>,
    pub(crate) scope: Arc<dyn StoreScope>,
}

impl TranscriptStore for ScopedTranscripts {
    fn get<'a>(&'a self, digest: &'a str) -> BoxFuture<'a, Option<Vec<ChatMessage>>> {
        let key = scoped_key(self.scope.as_ref(), digest);
        Box::pin(async move {
            match key {
                Ok(key) => self.inner.get(&key).await,
                Err(error) => {
                    // A miss makes the workflow send the whole window.
                    tracing::warn!(%error, "the transcript store has no namespace; a miss");
                    None
                }
            }
        })
    }

    fn put<'a>(
        &'a self,
        owner: WindowOwner<'a>,
        digest: &'a str,
        window: &'a [ChatMessage],
    ) -> BoxFuture<'a, ()> {
        let namespace = self.scope.namespace();
        Box::pin(async move {
            let namespace = match namespace {
                Ok(namespace) => namespace,
                Err(error) => {
                    tracing::warn!(%error, "the transcript store has no namespace; no put");
                    return;
                }
            };
            let namespace = namespace.as_deref();
            let session = owner
                .session
                .map(|session| SessionId::new(scoped(namespace, session.as_str())));
            let digest = scoped(namespace, digest);
            let owner = WindowOwner::new(owner.run, session.as_ref());
            self.inner.put(owner, &digest, window).await;
        })
    }

    fn count<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let key = scoped_key(self.scope.as_ref(), session.as_str());
        Box::pin(async move { self.inner.count(&SessionId::new(key?)).await })
    }

    fn erase<'a>(
        &'a self,
        session: &'a SessionId,
    ) -> BoxFuture<'a, Result<Option<u64>, AgentError>> {
        let key = scoped_key(self.scope.as_ref(), session.as_str());
        Box::pin(async move { self.inner.erase(&SessionId::new(key?)).await })
    }
}

/// Workspace blobs whose scopes are in the namespace of the caller.
///
/// The wrapper sits under the workspace codec. So the stored bytes and the
/// history of a run do not change.
#[derive(Debug)]
pub(crate) struct ScopedBlobs {
    pub(crate) inner: Arc<dyn WorkspaceBlobs>,
    pub(crate) scope: Arc<dyn StoreScope>,
}

impl WorkspaceBlobs for ScopedBlobs {
    fn put<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let key = scoped_key(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.put(&key?, digest, bytes).await })
    }

    fn get<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, AgentError>> {
        let key = scoped_key(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.get(&key?, digest).await })
    }

    fn list<'a>(&'a self, scope: &'a str) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        let key = scoped_key(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.list(&key?).await })
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<bool, AgentError>> {
        let key = scoped_key(self.scope.as_ref(), scope);
        Box::pin(async move { self.inner.delete(&key?, digest).await })
    }
}

/// A response cache index whose keys are in the namespace of the caller.
///
/// A cache entry holds its unscoped key, and the lookup checks that key.
/// So only the index key changes.
#[derive(Debug)]
pub(crate) struct ScopedIndex {
    pub(crate) inner: Arc<dyn CacheIndex>,
    pub(crate) scope: Arc<dyn StoreScope>,
}

impl ScopedIndex {
    fn key(&self, key: &CacheKey) -> Result<CacheKey, AgentError> {
        let namespace = self.scope.namespace()?;
        Ok(namespace.map_or_else(|| key.clone(), |namespace| key.in_namespace(&namespace)))
    }
}

impl CacheIndex for ScopedIndex {
    fn get<'a>(&'a self, key: &'a CacheKey) -> BoxFuture<'a, Result<Option<String>, AgentError>> {
        let scoped = self.key(key);
        Box::pin(async move { self.inner.get(&scoped?).await })
    }

    fn put<'a>(
        &'a self,
        key: &'a CacheKey,
        blob: String,
    ) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        let scoped = self.key(key);
        Box::pin(async move { self.inner.put(&scoped?, blob).await })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::error::ErrorKind;
    use crate::memory::InMemoryMemoryStore;
    use crate::transcript::InMemoryTranscriptStore;
    use crate::workspace::InMemoryWorkspaceBlobs;

    /// A scope that a test sets by hand.
    #[derive(Debug)]
    struct Fixed(Mutex<Result<Option<String>, ()>>);

    impl Default for Fixed {
        fn default() -> Self {
            Self(Mutex::new(Ok(None)))
        }
    }

    impl Fixed {
        fn set(&self, namespace: Result<Option<&str>, ()>) {
            *self.0.lock().unwrap() = namespace.map(|n| n.map(str::to_owned));
        }
    }

    impl StoreScope for Fixed {
        fn namespace(&self) -> Result<Option<String>, AgentError> {
            self.0
                .lock()
                .unwrap()
                .clone()
                .map_err(|()| AgentError::new(ErrorKind::Config, "no namespace"))
        }
    }

    fn add(text: &str) -> MemoryOp {
        MemoryOp::Add {
            block: "memory".to_owned(),
            text: text.to_owned(),
        }
    }

    fn entries(blocks: &[MemoryBlock]) -> Vec<String> {
        blocks
            .iter()
            .find(|block| block.label == "memory")
            .map(|block| block.entries.clone())
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn each_namespace_keeps_its_own_memory() {
        let inner = Arc::new(InMemoryMemoryStore::new());
        let fixed = Arc::new(Fixed::default());
        let store = ScopedMemory {
            inner: inner.clone(),
            scope: fixed.clone(),
        };
        let scope = MemoryScope::new("agent:support/u1");
        for (namespace, fact) in [(Some("tenant:a"), "alpha"), (Some("tenant:b"), "beta")] {
            fixed.set(Ok(namespace));
            store
                .apply(&scope, add(fact), &EditKey::new(fact))
                .await
                .unwrap();
        }
        fixed.set(Ok(Some("tenant:a")));
        assert_eq!(entries(&store.load(&scope).await.unwrap()), ["alpha"]);
        fixed.set(Ok(Some("tenant:b")));
        assert_eq!(entries(&store.load(&scope).await.unwrap()), ["beta"]);
        // No namespace keeps the key, so the control data stays where it is.
        fixed.set(Ok(None));
        assert_eq!(
            entries(&store.load(&scope).await.unwrap()),
            Vec::<String>::new()
        );
        let raw = MemoryScope::new("tenant:a/agent:support/u1");
        assert_eq!(entries(&inner.load(&raw).await.unwrap()), ["alpha"]);
    }

    #[tokio::test]
    async fn a_call_with_no_namespace_is_refused() {
        let fixed = Arc::new(Fixed::default());
        fixed.set(Err(()));
        let store = ScopedMemory {
            inner: Arc::new(InMemoryMemoryStore::new()),
            scope: fixed,
        };
        let error = store
            .load(&MemoryScope::new("agent:support/u1"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Config);
    }

    #[tokio::test]
    async fn a_transcript_window_and_its_session_are_scoped() {
        let inner = Arc::new(InMemoryTranscriptStore::default());
        let fixed = Arc::new(Fixed::default());
        let store = ScopedTranscripts {
            inner: inner.clone(),
            scope: fixed.clone(),
        };
        let session = SessionId::new("s1");
        let window = [ChatMessage::text(crate::message::ChatRole::User, "hi")];
        fixed.set(Ok(Some("tenant:a")));
        store
            .put(WindowOwner::new("run-1", Some(&session)), "d1", &window)
            .await;
        assert_eq!(store.get("d1").await.as_deref(), Some(&window[..]));
        assert!(inner.get("tenant:a/d1").await.is_some());
        fixed.set(Ok(Some("tenant:b")));
        assert!(store.get("d1").await.is_none());
        assert_eq!(store.erase(&session).await.unwrap(), Some(0));
        fixed.set(Ok(Some("tenant:a")));
        assert_eq!(store.erase(&session).await.unwrap(), Some(1));
        assert!(store.get("d1").await.is_none());
    }

    #[tokio::test]
    async fn workspace_blobs_are_scoped() {
        let inner = Arc::new(InMemoryWorkspaceBlobs::default());
        let fixed = Arc::new(Fixed::default());
        let blobs = ScopedBlobs {
            inner: inner.clone(),
            scope: fixed.clone(),
        };
        fixed.set(Ok(Some("tenant:a")));
        blobs.put("agent:x", "d1", b"a".to_vec()).await.unwrap();
        assert_eq!(blobs.list("agent:x").await.unwrap(), ["d1"]);
        assert_eq!(inner.list("tenant:a/agent:x").await.unwrap(), ["d1"]);
        fixed.set(Ok(Some("tenant:b")));
        assert_eq!(blobs.list("agent:x").await.unwrap(), Vec::<String>::new());
        assert!(blobs.get("agent:x", "d1").await.unwrap().is_none());
        assert!(!blobs.delete("agent:x", "d1").await.unwrap());
    }

    #[tokio::test]
    async fn a_cache_entry_of_one_namespace_misses_in_another() {
        let inner = Arc::new(crate::response_cache::InMemoryCacheIndex::default());
        let fixed = Arc::new(Fixed::default());
        let index = ScopedIndex {
            inner: inner.clone(),
            scope: fixed.clone(),
        };
        let key = CacheKey::from_digest("k");
        fixed.set(Ok(Some("tenant:a")));
        index.put(&key, "blob-a".to_owned()).await.unwrap();
        assert_eq!(index.get(&key).await.unwrap().as_deref(), Some("blob-a"));
        assert!(inner.get(&key).await.unwrap().is_none());
        fixed.set(Ok(Some("tenant:b")));
        assert!(index.get(&key).await.unwrap().is_none());
        fixed.set(Ok(None));
        assert!(index.get(&key).await.unwrap().is_none());
    }
}
