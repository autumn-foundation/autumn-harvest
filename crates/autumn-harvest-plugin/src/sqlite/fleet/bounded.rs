//! A bounded wait for a call that runs in a task of its own.

use std::time::Duration;

/// Run `call` in a task of its own, and wait at most `budget` for it.
/// `None` when the budget ends first.
///
/// A call past the budget runs on in its task. A plain timeout drops the
/// call in flight. A dropped `SyncConnectionWrapper` call blocks its thread
/// until the statement ends. On a current-thread runtime, the drop panics.
pub(super) async fn within<F>(budget: Duration, call: F) -> Option<Result<F::Output, String>>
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

    use super::super::block_on_bounded;
    use super::*;

    /// A call past its budget runs on in its own task. The bounded wait then
    /// ends at the budget with no panic, also on a current-thread runtime.
    #[tokio::test]
    async fn a_database_call_past_its_budget_ends_the_wait_cleanly() {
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
        let insert = async move {
            let mut conn = pool.get().await.unwrap();
            conn.batch_execute("INSERT INTO budget_probe VALUES (1)")
                .await
                .is_ok()
        };

        let waited = block_on_bounded(within(Duration::from_millis(100), insert));

        assert!(matches!(waited, Ok(None)), "{waited:?}");
        holder.join().unwrap();
    }
}
