//! The results of local bodies whose attempt did not commit.
//!
//! A local body runs outside a transaction. After the body, one transaction
//! appends the attempt. That append can fail: Postgres can abort it to
//! break a deadlock past its retries, or the connection can break. The
//! workflow task then runs again, and its replay asks for the same attempt.
//! Without a kept result the body runs again, so its side effects repeat.
//!
//! [`KeptLocalAttempts`] holds such a result in the worker process. The next
//! inline run of the same attempt takes it and appends it, and runs no body.
//! The `SQLite` driver keeps the verdict of a remote local body in the same
//! way, and settles it once.
//!
//! The store is process memory. A claim of the task in another process
//! runs the body again. An entry goes after [`KEPT_LOCAL_TTL`], or when the
//! store holds [`KEPT_LOCAL_CAPACITY`] entries and a new one comes.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::llm_ledger::LlmCall;
use crate::types::{ActivityExecId, ExecutionId};
use crate::write_ledger::StagedWrites;

/// How long a kept result waits for the next claim of its task.
///
/// The default workflow task timeout is 10 seconds, and a reset task is
/// claimed again at once. So the next claim comes long before this time.
pub const KEPT_LOCAL_TTL: Duration = Duration::from_mins(10);

/// The most results that the store keeps. A new result past this count
/// removes the oldest one.
pub const KEPT_LOCAL_CAPACITY: usize = 1024;

/// The key of one attempt: the run, the local activity and its attempt.
type AttemptKey = (ExecutionId, ActivityExecId, u32);

/// The result of one local body that history does not record yet.
#[derive(Debug, Clone)]
pub struct KeptLocalAttempt {
    /// The registered name of the local activity. A take with another name
    /// finds nothing.
    pub activity_name: String,
    /// The output of the body, or its error text.
    pub result: Result<serde_json::Value, String>,
    /// The LLM calls of the body (issue #1996).
    pub llm_calls: Vec<LlmCall>,
    /// The write ledger entries that the body staged (issue #3073).
    pub staged_writes: Option<StagedWrites>,
}

/// The kept results of one worker process. See the module docs.
#[derive(Default)]
pub struct KeptLocalAttempts {
    entries: Mutex<HashMap<AttemptKey, (Instant, KeptLocalAttempt)>>,
}

/// Show the count of the kept results only. A result can hold user data.
impl std::fmt::Debug for KeptLocalAttempts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptLocalAttempts")
            .field("count", &self.len())
            .finish()
    }
}

impl KeptLocalAttempts {
    /// Keep `kept` as the result of `attempt` of `activity_id` in `exec`.
    pub fn keep(
        &self,
        exec: ExecutionId,
        activity_id: ActivityExecId,
        attempt: u32,
        kept: KeptLocalAttempt,
    ) {
        self.keep_at(Instant::now(), (exec, activity_id, attempt), kept);
    }

    /// Take the kept result of `attempt` of `activity_id` in `exec`, if
    /// one is there for `activity_name` and its time is not over.
    pub fn take(
        &self,
        exec: ExecutionId,
        activity_id: ActivityExecId,
        attempt: u32,
        activity_name: &str,
    ) -> Option<KeptLocalAttempt> {
        self.take_at(Instant::now(), (exec, activity_id, attempt), activity_name)
    }

    /// The count of the results that the store holds now.
    fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether the store holds no result.
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn keep_at(&self, now: Instant, key: AttemptKey, kept: KeptLocalAttempt) {
        let mut entries = self.lock();
        entries.retain(|_, (at, _)| now.saturating_duration_since(*at) < KEPT_LOCAL_TTL);
        if entries.len() >= KEPT_LOCAL_CAPACITY && !entries.contains_key(&key) {
            let oldest = entries
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(key, _)| *key);
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        entries.insert(key, (now, kept));
    }

    fn take_at(
        &self,
        now: Instant,
        key: AttemptKey,
        activity_name: &str,
    ) -> Option<KeptLocalAttempt> {
        let (at, kept) = self.lock().remove(&key)?;
        (now.saturating_duration_since(at) < KEPT_LOCAL_TTL && kept.activity_name == activity_name)
            .then_some(kept)
    }

    /// The entries. A poisoned lock still holds whole entries, because each
    /// change is one map call.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<AttemptKey, (Instant, KeptLocalAttempt)>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(name: &str, output: i64) -> KeptLocalAttempt {
        KeptLocalAttempt {
            activity_name: name.to_owned(),
            result: Ok(serde_json::json!(output)),
            llm_calls: Vec::new(),
            staged_writes: None,
        }
    }

    #[test]
    fn a_kept_result_is_taken_once() {
        let store = KeptLocalAttempts::default();
        let exec = ExecutionId::new();
        let activity = ActivityExecId::new();
        store.keep(exec, activity, 1, kept("charge", 7));
        assert!(store.take(exec, activity, 2, "charge").is_none());
        let taken = store.take(exec, activity, 1, "charge").expect("kept");
        assert_eq!(taken.result, Ok(serde_json::json!(7)));
        assert!(store.take(exec, activity, 1, "charge").is_none());
        assert!(store.is_empty());
    }

    #[test]
    fn another_activity_name_finds_nothing() {
        let store = KeptLocalAttempts::default();
        let exec = ExecutionId::new();
        let activity = ActivityExecId::new();
        store.keep(exec, activity, 1, kept("charge", 7));
        assert!(store.take(exec, activity, 1, "refund").is_none());
    }

    #[test]
    fn an_old_result_is_not_taken() {
        let store = KeptLocalAttempts::default();
        let key = (ExecutionId::new(), ActivityExecId::new(), 1);
        let then = Instant::now();
        store.keep_at(then, key, kept("charge", 7));
        assert!(
            store
                .take_at(then + KEPT_LOCAL_TTL, key, "charge")
                .is_none()
        );
    }

    #[test]
    fn a_full_store_removes_the_oldest_result() {
        let store = KeptLocalAttempts::default();
        let exec = ExecutionId::new();
        let then = Instant::now();
        let first = (exec, ActivityExecId::new(), 1);
        store.keep_at(then, first, kept("charge", 0));
        for n in 1..KEPT_LOCAL_CAPACITY {
            let at = then + Duration::from_millis(u64::try_from(n).unwrap());
            store.keep_at(at, (exec, ActivityExecId::new(), 1), kept("charge", 1));
        }
        assert_eq!(store.len(), KEPT_LOCAL_CAPACITY);
        let later = then + Duration::from_secs(5);
        let last = (exec, ActivityExecId::new(), 1);
        store.keep_at(later, last, kept("charge", 2));
        assert_eq!(store.len(), KEPT_LOCAL_CAPACITY);
        assert!(store.take_at(later, first, "charge").is_none());
        assert!(store.take_at(later, last, "charge").is_some());
    }
}
