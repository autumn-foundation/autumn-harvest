//! The built DAGs of recent pins, in process memory.
//!
//! A cold decision replays its run from history. Each one parsed, hashed and
//! built the pinned document again, although a pin never changes in a run.
//! This cache keeps the built DAG of each recent pin.
//!
//! # It cannot change a result
//!
//! The hash only finds an entry. A hit also needs the whole pin to equal the
//! pin that the entry was built from, value by value. A build is a pure
//! function of the pin, so a hit gives what a new build gives. A document
//! that was changed under its old hash is not equal. It takes the full path
//! and fails there with
//! [`HashMismatch`](super::StoredDagError::HashMismatch). A failed load is
//! never stored.
//!
//! # Bounds
//!
//! The cache drops its least recently used entries when it holds more than
//! [`MAX_ENTRIES`] DAGs or more than [`MAX_JSON_BYTES`] of documents.
//! A built DAG keeps about 24 bytes of heap per byte of its document
//! (`docs/performance-stored-dag-cache.md`). So a full cache is near 25 MB.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use lru::LruCache;
use serde_json::Value;

use crate::dag::DagDefinition;

/// The most DAGs in the cache.
const MAX_ENTRIES: NonZeroUsize = NonZeroUsize::new(128).unwrap();

/// The most canonical JSON bytes behind the cached DAGs. It holds at least
/// four documents of [`MAX_DOCUMENT_BYTES`](super::MAX_DOCUMENT_BYTES).
const MAX_JSON_BYTES: usize = 1024 * 1024;

struct Entry {
    /// The pin that `dag` was built from.
    pin: Value,
    dag: Arc<DagDefinition>,
    json_bytes: usize,
}

/// Built DAGs by content hash, with two bounds.
pub(super) struct DagCache {
    entries: LruCache<String, Arc<Entry>>,
    json_bytes: usize,
    max_json_bytes: usize,
}

impl DagCache {
    pub(super) fn new(max_entries: NonZeroUsize, max_json_bytes: usize) -> Self {
        Self {
            entries: LruCache::new(max_entries),
            json_bytes: 0,
            max_json_bytes,
        }
    }

    fn get(&mut self, hash: &str) -> Option<Arc<Entry>> {
        self.entries.get(hash).cloned()
    }

    /// Store a DAG that was built from `pin`, whose hash was checked.
    pub(super) fn put(
        &mut self,
        hash: String,
        pin: Value,
        dag: Arc<DagDefinition>,
        json_bytes: usize,
    ) {
        if json_bytes > self.max_json_bytes {
            return;
        }
        let entry = Arc::new(Entry {
            pin,
            dag,
            json_bytes,
        });
        // `push` gives back the entry that it replaced or evicted.
        if let Some((_, old)) = self.entries.push(hash, entry) {
            self.json_bytes -= old.json_bytes;
        }
        self.json_bytes += json_bytes;
        while self.json_bytes > self.max_json_bytes {
            let Some((_, old)) = self.entries.pop_lru() else {
                break;
            };
            self.json_bytes -= old.json_bytes;
        }
    }

    #[cfg(test)]
    pub(super) fn sizes(&self) -> (usize, usize) {
        (self.entries.len(), self.json_bytes)
    }
}

/// The cache of this process.
pub(super) fn shared() -> &'static Mutex<DagCache> {
    static CACHE: OnceLock<Mutex<DagCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(DagCache::new(MAX_ENTRIES, MAX_JSON_BYTES)))
}

/// The DAG that was built from a pin equal to `pin`.
pub(super) fn lookup(cache: &Mutex<DagCache>, pin: &Value) -> Option<Arc<DagDefinition>> {
    let hash = pin.get("hash")?.as_str()?;
    // The guard drops here, so the compare does not block another worker.
    let entry = cache
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(hash)?;
    same_json(&entry.pin, pin).then(|| Arc::clone(&entry.dag))
}

/// True when both values have the same canonical JSON text.
///
/// `Value::eq` is too weak. It finds `0.0` and `-0.0` equal, and it can
/// ignore the key order of an object. Both change the text and the hash.
pub(super) fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            a == b && a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits)
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_json(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ka, a), (kb, b))| ka == kb && same_json(a, b))
        }
        _ => a == b,
    }
}
