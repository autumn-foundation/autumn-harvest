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
//! The process store is memory. An entry goes after [`KEPT_LOCAL_TTL`], or
//! when the store holds [`KEPT_LOCAL_CAPACITY`] entries and a new one comes.
//!
//! The [`durable`] store writes the same result to
//! `harvest_kept_local_results`. So a claim of the task in another process
//! takes it too, and runs no body.
//!
//! # Contract
//!
//! - The worker keeps a result in both stores. The process store comes
//!   first, so a cancelled keep still leaves the result in this process. The
//!   durable write is best effort: a broken connection can fail it, and then
//!   only this process has the result.
//! - No keep writes a row for a terminal or erased run.
//! - A durable row does not hold the write ledger entries of the body. The
//!   keep writes them to the ledger, in the transaction of the row. The
//!   ledger insert ignores a repeat, so a second write of them adds nothing.
//! - Only a run that resumes a scheduled local activity reads the durable
//!   store. A first run of a local activity sends no extra query.
//! - The append of a taken result deletes its row after the commit. A row
//!   that stays names an attempt that history already records, so no take
//!   reads it. Retention and erasure delete it with the run.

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

/// The durable store of kept results. See the module docs.
pub mod durable {
    use diesel::QueryableByName;
    use diesel::sql_types::{Bool, Int4, Jsonb, Nullable, Text, Uuid as SqlUuid};
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
    use serde_json::{Value, json};

    use super::KeptLocalAttempt;
    use crate::error::{HarvestError, HarvestResult, database_error};
    use crate::llm_ledger::LlmCall;
    use crate::payload_codec::PayloadCodecs;
    use crate::types::{ActivityExecId, ExecutionId};

    /// Keep one result. A second keep of the same attempt replaces it.
    const KEEP_QUERY: &str = "\
        INSERT INTO harvest_kept_local_results \
            (workflow_exec_id, activity_id, attempt, activity_name, succeeded, \
             output, error, llm_calls) \
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
        ON CONFLICT (workflow_exec_id, activity_id, attempt) DO UPDATE SET \
            activity_name = EXCLUDED.activity_name, \
            succeeded = EXCLUDED.succeeded, \
            output = EXCLUDED.output, \
            error = EXCLUDED.error, \
            llm_calls = EXCLUDED.llm_calls, \
            kept_at = NOW()";

    /// The state and input of the run. The lock waits for a terminal write
    /// and for an erasure, which both hold the row `FOR UPDATE`.
    const RUN_QUERY: &str = "\
        SELECT state, input FROM harvest_workflow_executions \
         WHERE id = $1 FOR KEY SHARE";

    /// The kept result of one attempt.
    const TAKE_QUERY: &str = "\
        SELECT activity_name, succeeded, output, error, llm_calls \
          FROM harvest_kept_local_results \
         WHERE workflow_exec_id = $1 AND activity_id = $2 AND attempt = $3";

    /// Delete the kept result of one attempt.
    const FORGET_QUERY: &str = "\
        DELETE FROM harvest_kept_local_results \
         WHERE workflow_exec_id = $1 AND activity_id = $2 AND attempt = $3";

    /// Delete every kept result of one run.
    const FORGET_RUN_QUERY: &str = "\
        DELETE FROM harvest_kept_local_results WHERE workflow_exec_id = $1";

    #[derive(QueryableByName)]
    struct RunRow {
        #[diesel(sql_type = Text)]
        state: String,
        #[diesel(sql_type = Jsonb)]
        input: Value,
    }

    #[derive(QueryableByName)]
    struct KeptRow {
        #[diesel(sql_type = Text)]
        activity_name: String,
        #[diesel(sql_type = Bool)]
        succeeded: bool,
        #[diesel(sql_type = Nullable<Jsonb>)]
        output: Option<Value>,
        #[diesel(sql_type = Nullable<Text>)]
        error: Option<String>,
        #[diesel(sql_type = Jsonb)]
        llm_calls: Value,
    }

    /// Write `kept` as the result of `attempt` of `activity_id` in `exec`.
    ///
    /// The write ledger entries of `kept` go to the ledger in the same
    /// transaction. Returns `kept` without them, for the process store.
    ///
    /// Returns `None` and writes nothing when the run is gone, terminal or
    /// erased. No claim takes the result of such a run. The keep reads the
    /// run row `FOR KEY SHARE`, so it waits for a terminal write or an
    /// erasure, and a late keep cannot restore erased output.
    ///
    /// # Errors
    ///
    /// A codec error, a write ledger error or a database error. The caller
    /// keeps the whole result in the process store then.
    pub async fn keep(
        conn: &mut AsyncPgConnection,
        codecs: &PayloadCodecs,
        exec: ExecutionId,
        activity_id: ActivityExecId,
        attempt: u32,
        kept: KeptLocalAttempt,
    ) -> HarvestResult<Option<KeptLocalAttempt>> {
        let (output, error) = match &kept.result {
            Ok(output) => (Some(codecs.encode_payload(output)?), None),
            Err(error) => (None, Some(error.clone())),
        };
        let attempt = attempt_column(attempt)?;
        let llm_calls = llm_calls_json(&kept.llm_calls);
        let KeptLocalAttempt {
            activity_name,
            result,
            llm_calls: calls,
            staged_writes,
        } = kept;
        let name = activity_name.as_str();
        let written = Box::pin(conn.transaction::<bool, HarvestError, _>(async |conn| {
            let run: Option<RunRow> = diesel::sql_query(RUN_QUERY)
                .bind::<SqlUuid, _>(exec.as_uuid())
                .get_results(conn)
                .await
                .map_err(database_error)?
                .into_iter()
                .next();
            let open = run.is_some_and(|run| {
                !crate::erase::is_terminal_state(&run.state)
                    && !crate::erase::execution_input_is_erased(&run.input)
            });
            if !open {
                return Ok(false);
            }
            diesel::sql_query(KEEP_QUERY)
                .bind::<SqlUuid, _>(exec.as_uuid())
                .bind::<SqlUuid, _>(activity_id.as_uuid())
                .bind::<Int4, _>(attempt)
                .bind::<Text, _>(name)
                .bind::<Bool, _>(output.is_some())
                .bind::<Nullable<Jsonb>, _>(output.as_ref())
                .bind::<Nullable<Text>, _>(error.as_deref())
                .bind::<Jsonb, _>(&llm_calls)
                .execute(conn)
                .await
                .map_err(database_error)?;
            if let Some(staged) = &staged_writes {
                crate::write_ledger::pg::insert_staged(conn, staged.clone()).await?;
            }
            Ok(true)
        }))
        .await?;
        Ok(written.then_some(KeptLocalAttempt {
            activity_name,
            result,
            llm_calls: calls,
            staged_writes: None,
        }))
    }

    /// The kept result of `attempt` of `activity_id` in `exec`, if one is
    /// there for `activity_name`. The row stays until [`forget`].
    ///
    /// # Errors
    ///
    /// A database error, or a codec error when the output does not decode.
    pub async fn take(
        conn: &mut AsyncPgConnection,
        codecs: &PayloadCodecs,
        exec: ExecutionId,
        activity_id: ActivityExecId,
        attempt: u32,
        activity_name: &str,
    ) -> HarvestResult<Option<KeptLocalAttempt>> {
        let row: Option<KeptRow> = diesel::sql_query(TAKE_QUERY)
            .bind::<SqlUuid, _>(exec.as_uuid())
            .bind::<SqlUuid, _>(activity_id.as_uuid())
            .bind::<Int4, _>(attempt_column(attempt)?)
            .get_results(conn)
            .await
            .map_err(database_error)?
            .into_iter()
            .next();
        let Some(row) = row.filter(|row| row.activity_name == activity_name) else {
            return Ok(None);
        };
        let result = match (row.succeeded, row.output, row.error) {
            (true, Some(output), _) => Ok(codecs.decode_payload(&output)?),
            (false, _, Some(error)) => Err(error),
            _ => {
                return Err(HarvestError::Database(
                    "a kept local result has no outcome".to_string(),
                ));
            }
        };
        Ok(Some(KeptLocalAttempt {
            activity_name: row.activity_name,
            result,
            llm_calls: llm_calls_of(&row.llm_calls),
            staged_writes: None,
        }))
    }

    /// Delete the kept result of `attempt` of `activity_id` in `exec`.
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn forget(
        conn: &mut AsyncPgConnection,
        exec: ExecutionId,
        activity_id: ActivityExecId,
        attempt: u32,
    ) -> HarvestResult<()> {
        diesel::sql_query(FORGET_QUERY)
            .bind::<SqlUuid, _>(exec.as_uuid())
            .bind::<SqlUuid, _>(activity_id.as_uuid())
            .bind::<Int4, _>(attempt_column(attempt)?)
            .execute(conn)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    /// Delete every kept result of `exec`. Returns the rows deleted.
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn forget_run(
        conn: &mut AsyncPgConnection,
        exec: ExecutionId,
    ) -> HarvestResult<usize> {
        diesel::sql_query(FORGET_RUN_QUERY)
            .bind::<SqlUuid, _>(exec.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)
    }

    /// The attempt as its column type.
    fn attempt_column(attempt: u32) -> HarvestResult<i32> {
        i32::try_from(attempt)
            .map_err(|_| HarvestError::Config(format!("local attempt {attempt} is out of range")))
    }

    /// The LLM calls as a JSON array.
    pub(super) fn llm_calls_json(calls: &[LlmCall]) -> Value {
        Value::Array(
            calls
                .iter()
                .map(|call| {
                    json!({
                        "model": call.model(),
                        "input_tokens": call.input_tokens(),
                        "output_tokens": call.output_tokens(),
                        "cost_usd_micros": call.cost_usd_micros(),
                        "latency_nanos": call
                            .latency()
                            .map(|latency| u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX)),
                    })
                })
                .collect(),
        )
    }

    /// The LLM calls of a JSON array. An element of another shape gives no
    /// call.
    pub(super) fn llm_calls_of(value: &Value) -> Vec<LlmCall> {
        let Some(calls) = value.as_array() else {
            return Vec::new();
        };
        calls
            .iter()
            .filter_map(|call| {
                let model = call.get("model")?.as_str()?;
                let input = call.get("input_tokens")?.as_u64()?;
                let output = call.get("output_tokens")?.as_u64()?;
                let mut parsed = LlmCall::new(model, input, output);
                if let Some(cost) = call.get("cost_usd_micros").and_then(Value::as_u64) {
                    parsed = parsed.with_cost_usd_micros(cost);
                }
                if let Some(nanos) = call.get("latency_nanos").and_then(Value::as_u64) {
                    parsed = parsed.with_latency(std::time::Duration::from_nanos(nanos));
                }
                Some(parsed)
            })
            .collect()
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

    #[test]
    fn llm_calls_keep_each_field() {
        let calls = vec![
            LlmCall::new("model-a", 10, 20)
                .with_cost_usd_micros(300)
                .with_latency(Duration::from_millis(1500)),
            LlmCall::new("model-b", 1, 2),
        ];
        let json = durable::llm_calls_json(&calls);
        assert_eq!(durable::llm_calls_of(&json), calls);
    }

    #[test]
    fn llm_calls_of_another_shape_give_none() {
        let none: Vec<LlmCall> = Vec::new();
        assert_eq!(
            durable::llm_calls_of(&serde_json::json!({"model": "x"})),
            none
        );
        assert_eq!(
            durable::llm_calls_of(&serde_json::json!([{"model": "x"}])),
            none
        );
    }
}
