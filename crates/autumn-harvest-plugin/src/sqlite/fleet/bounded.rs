//! A bounded wait for a call that runs to its end in a task of its own.

use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

/// Run `call` to its end in a task of its own, and wait at most `budget`
/// for it on this synchronous thread. `Ok(None)` when the budget ends
/// first.
///
/// A call past the budget runs on to its end. A plain timeout drops the
/// call in flight. A dropped `SyncConnectionWrapper` call blocks its thread
/// until the statement ends. On a current-thread runtime, the drop panics.
///
/// On a worker thread of a multi-thread runtime, the call runs in a task of
/// that runtime. The runtime first moves its other tasks to other threads,
/// and this thread waits. Elsewhere, such as on a current-thread runtime,
/// this thread drives the other tasks of the app. So the call runs on a
/// detached thread, with a runtime of its own. That runtime lives until the
/// call ends, so the end of the wait never drops the call.
///
/// # Errors
///
/// Returns a message when the call task fails, or when its thread or its
/// runtime cannot start.
pub(super) fn wait_at_most<F>(budget: Duration, call: F) -> Result<Option<F::Output>, String>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    if let Ok(tokio) = tokio::runtime::Handle::try_current()
        && tokio.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
    {
        return tokio::task::block_in_place(|| tokio.block_on(within(budget, call))).transpose();
    }
    let (sent, answer) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("harvest-bounded-call".to_owned())
        .spawn(move || {
            let output = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map(|own| own.block_on(call))
                .map_err(|error| format!("a runtime for a bounded call: {error}"));
            // A wait that ended at its budget no longer reads the output.
            let _ = sent.send(output);
        })
        .map_err(|error| format!("a thread for a bounded call: {error}"))?;
    match answer.recv_timeout(budget) {
        Ok(output) => output.map(Some),
        Err(RecvTimeoutError::Timeout) => Ok(None),
        Err(RecvTimeoutError::Disconnected) => Err("the bounded call panicked".to_owned()),
    }
}

/// Run `call` in a task of the current runtime, and wait at most `budget`
/// for it. `None` when the budget ends first. The task then runs on.
async fn within<F>(budget: Duration, call: F) -> Option<Result<F::Output, String>>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let task = tokio::spawn(call);
    let joined = tokio::time::timeout(budget, task).await.ok()?;
    Some(joined.map_err(|error| format!("the call task failed: {error}")))
}

#[cfg(test)]
mod tests {
    use diesel_async::SimpleAsyncConnection as _;

    use super::*;

    /// A call past its budget runs on to its end. The bounded wait ends at
    /// the budget with no panic, on a current-thread runtime.
    #[tokio::test]
    async fn a_database_call_past_its_budget_ends_the_wait_at_the_budget() {
        past_its_budget().await;
    }

    /// As [`a_database_call_past_its_budget_ends_the_wait_at_the_budget`],
    /// on a multi-thread runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_database_call_past_its_budget_ends_the_wait_at_the_budget_on_many_threads() {
        past_its_budget().await;
    }

    /// Wait 100 ms for an insert that a lock holds for 500 ms. The wait
    /// must end well before the lock ends, and the insert must still end.
    async fn past_its_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.db");
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!("sqlite://{}", path.display())),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .unwrap()
        .unwrap();
        let mut conn = pool.get().await.unwrap();
        conn.batch_execute("CREATE TABLE budget_probe (x INTEGER)")
            .await
            .unwrap();
        drop(conn);
        // The lock holds each write, and a thread of its own ends it.
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            lock.execute_batch("COMMIT").unwrap();
        });
        let (ended, end) = std::sync::mpsc::channel();
        let insert = async move {
            let mut conn = pool.get().await.unwrap();
            let inserted = conn
                .batch_execute("INSERT INTO budget_probe VALUES (1)")
                .await
                .is_ok();
            let _ = ended.send(inserted);
            inserted
        };

        let start = std::time::Instant::now();
        let waited = wait_at_most(Duration::from_millis(100), insert);
        let elapsed = start.elapsed();

        assert!(matches!(waited, Ok(None)), "{waited:?}");
        assert!(
            elapsed < Duration::from_millis(400),
            "the wait ends at the budget, not at the end of the lock: {elapsed:?}"
        );
        holder.join().unwrap();
        assert_eq!(
            end.recv_timeout(Duration::from_secs(10)),
            Ok(true),
            "the call runs on to its end"
        );
    }
}
