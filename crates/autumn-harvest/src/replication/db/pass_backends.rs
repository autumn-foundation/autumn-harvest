//! Pass locks and the backends that a fenced pass holds.

use diesel::sql_types::{BigInt, Integer};
use diesel_async::RunQueryDsl;

use crate::error::{HarvestResult, database_error};

/// Take one shard's pass lock shared, for a fenced pass (issue #1823).
/// `$1` is [`fence_pass_lock_key`]. Shards on one database have separate
/// locks, so a pass on one shard does not block a bump of another.
pub(super) const FENCE_PASS_LOCK_SHARED: &str = "SELECT pg_advisory_xact_lock_shared($1)";
/// Take one shard's pass lock exclusive, for a bump (issue #1823).
pub(super) const FENCE_PASS_LOCK_EXCLUSIVE: &str = "SELECT pg_advisory_xact_lock($1)";

/// The single-argument advisory key for a shard's fence pass lock
/// (issue #1823).
///
/// The key uses the single-argument form for the reason that
/// [`heartbeat_lock_key`](super::heartbeat::heartbeat_lock_key) gives: `queue_pause` owns the two-argument
/// form. The issue number fills the high word, so the key is outside
/// the `hashtext` range and differs from the heartbeat key. The shard id
/// fills the low word.
#[allow(clippy::cast_sign_loss)]
pub const fn fence_pass_lock_key(shard_id: i32) -> i64 {
    (1823_i64 << 32) | (shard_id as u32 as i64)
}

/// The single-argument advisory key that serializes a new generation row
/// with the fenced passes on its database (issue #1823).
///
/// Every pass guard takes it shared. Provisioning a new row takes it
/// exclusive, so the row waits for every pass already running. A pass
/// guards only the rows it saw, so a row provisioned mid-pass would have
/// no barrier. The high word differs from [`fence_pass_lock_key`] and the
/// heartbeat key, so no shard id can collide with it.
pub const PROVISION_LOCK_KEY: i64 = 18_230_i64 << 32;
/// The error a pass gets when its fence guard loses its session.
pub(super) const FENCE_PASS_LOST: &str = "the DR fence session ended, so the pass stopped. A fence \
                               bump can commit after that point. Run the pass again.";
/// How long a guard waits for its pass locks and its check (issue #1823).
/// It stays below the bump's lock timeout. An operation that meets a
/// bump then gives up, and its other guards drop before that bump times
/// out.
pub(super) const FENCE_LOCK_WAIT_SQL: &str = "SET LOCAL lock_timeout = '2000ms'";
/// The error a pass gets when [`fenced_checkout`](super::fenced_checkout) gives up on a pool.
pub(super) const FENCE_PASS_ABANDONED: &str = "a fenced pass could not check out a pooled connection \
                                    in time, so it released its DR fence guards. The next \
                                    pass tries again.";

/// The longest a checkout waits inside a pass that holds fence guards
/// (issue #1823). It stays below the bump's lock timeout, so a pass
/// parked on an exhausted pool cannot hold a bump off.
pub const FENCED_CHECKOUT_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

tokio::task_local! {
    /// Set while [`run_fenced_pass`] runs a pass under guards (issue
    /// #1823). A [`fenced_checkout`] that times out cancels its token,
    /// and the pass is abandoned so that its guards drop. Each checkout
    /// records its backend here, so a stopped pass can end it.
    pub(super) static PASS_SCOPE: PassScope;
}

/// What [`run_fenced_pass`](super::run_fenced_pass) shares with the pass it runs (issue #1823).
#[derive(Clone)]
pub(super) struct PassScope {
    pub(super) abandon: tokio_util::sync::CancellationToken,
    pub(super) backends: std::sync::Arc<PassBackends>,
}

/// How long a stopped pass waits for the backends it ends (issue #1823).
/// A guard sees its loss at its next ping. This wait adds at most one
/// more second, and a bump waits out both ([`BUMP_WRITER_GRACE`](super::BUMP_WRITER_GRACE)). So the
/// wait ends before such a bump commits.
pub(super) const PASS_STOP_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

/// Where a stopped pass opens the connection that ends a backend (issue
/// #1823).
#[derive(Clone)]
pub(super) enum BackendHome {
    /// A backend of a connection of this pool.
    Pool(crate::worker::DbPool),
    /// A backend of a connection opened from this DSN, outside any pool.
    Dsn(std::sync::Arc<str>),
}

/// The backends of the connections that a fenced pass holds (issue
/// #1823).
#[derive(Default)]
pub(super) struct PassBackends {
    next: std::sync::atomic::AtomicU64,
    held: std::sync::Mutex<std::collections::HashMap<u64, (BackendHome, i32)>>,
}

impl PassBackends {
    /// Record that the pass holds backend `pid` of `home`.
    pub(super) fn hold(self: &std::sync::Arc<Self>, home: BackendHome, pid: i32) -> HeldBackend {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, (home, pid));
        HeldBackend {
            backends: std::sync::Arc::clone(self),
            id,
        }
    }

    /// End every backend the pass still holds, and wait until each exits.
    ///
    /// The server rolls back the statement and the transaction of an
    /// ended backend. So a write the pass already sent cannot commit
    /// after a bump. Each wait is at most [`PASS_STOP_BOUND`].
    pub(super) async fn stop(&self) {
        // The pass drops next, so the records are no longer needed. Taking
        // them frees the lock before the waits below.
        let held = std::mem::take(
            &mut *self
                .held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let stops = held.into_values().map(|(home, pid)| async move {
            let outcome = tokio::time::timeout(PASS_STOP_BOUND, end_backend(&home, pid)).await;
            (pid, outcome)
        });
        for (pid, outcome) in futures::future::join_all(stops).await {
            let error = match outcome {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "the backend did not exit in time".to_string(),
            };
            tracing::warn!(
                pid,
                error = %error,
                "a stopped DR fence pass could not end a backend it held"
            );
        }
    }
}

/// End backend `pid` on the database of `home`, and wait until it exits
/// (issue #1823).
///
/// The stopped pass can hold every connection of a pool. So this opens
/// its own connection outside the pool, as a fence guard does.
async fn end_backend(home: &BackendHome, pid: i32) -> HarvestResult<()> {
    use deadpool::managed::Manager as _;
    #[derive(diesel::QueryableByName)]
    struct Alive {
        #[diesel(sql_type = BigInt)]
        alive: i64,
    }
    let mut conn = match home {
        BackendHome::Pool(pool) => pool
            .manager()
            .create()
            .await
            .map_err(|error| crate::error::HarvestError::Database(error.to_string()))?,
        BackendHome::Dsn(dsn) => crate::pg_tls::connect(dsn)
            .await
            .map_err(|error| crate::error::HarvestError::Database(error.to_string()))?,
    };
    diesel::sql_query("SELECT pg_terminate_backend($1)")
        .bind::<Integer, _>(pid)
        .execute(&mut conn)
        .await
        .map_err(database_error)?;
    loop {
        let rows: Vec<Alive> =
            diesel::sql_query("SELECT count(*) AS alive FROM pg_stat_activity WHERE pid = $1")
                .bind::<Integer, _>(pid)
                .load(&mut conn)
                .await
                .map_err(database_error)?;
        if <[Alive]>::first(&rows).is_none_or(|row| row.alive == 0) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A record that a fenced pass holds a backend. Dropping it ends the
/// record.
pub(super) struct HeldBackend {
    backends: std::sync::Arc<PassBackends>,
    id: u64,
}

impl Drop for HeldBackend {
    fn drop(&mut self) {
        self.backends
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}
