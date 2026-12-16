//! Pooled connections that join a fenced pass.

use diesel::sql_types::Integer;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};

use super::PASS_SCOPE;

use super::{BackendHome, FENCED_CHECKOUT_BOUND, HeldBackend};

/// A pooled connection from [`fenced_checkout`] or [`fenced_acquire`]
/// (issue #1823). It dereferences to the connection.
///
/// Inside a pass that [`run_fenced_pass`](super::run_fenced_pass) runs under guards, the pass
/// records the connection's backend while it holds the connection. A
/// dropped future does not cancel a statement the server already runs.
/// So a pass that stops ends each backend it still holds, before it
/// drops. A statement it sent then cannot commit after a bump.
///
/// A connection checked out before its pass starts calls
/// [`FencedConn::join_pass`] inside the pass.
pub struct FencedConn {
    // The record drops first, so the backend is out of the record
    // before the pool can lend it again.
    held: Option<HeldBackend>,
    conn: crate::pool::PooledConn,
    pool: crate::worker::DbPool,
}

impl FencedConn {
    /// The pooled connection. The pass then no longer records it, so a
    /// stopped pass does not end its backend.
    pub fn into_pooled(self) -> crate::pool::PooledConn {
        self.conn
    }

    /// Record this connection in the pass this task runs, if any
    /// (issue #1823). A connection checked out before the pass started
    /// calls this inside the pass. A stopped pass then ends its backend
    /// too.
    ///
    /// # Errors
    ///
    /// [`crate::error::HarvestError::Database`] when the backend id
    /// cannot be read.
    pub async fn join_pass(&mut self) -> HarvestResult<()> {
        if self.held.is_none() {
            self.held = hold_in_pass(BackendHome::Pool(self.pool.clone()), &mut self.conn).await?;
        }
        Ok(())
    }

    /// `conn` from `pool`, recorded in the pass this task runs, if any.
    async fn in_pass(
        pool: &crate::worker::DbPool,
        conn: crate::pool::PooledConn,
    ) -> HarvestResult<Self> {
        let mut fenced = Self::outside_pass(pool, conn);
        fenced.join_pass().await?;
        Ok(fenced)
    }

    /// `conn` from `pool`, with no record.
    fn outside_pass(pool: &crate::worker::DbPool, conn: crate::pool::PooledConn) -> Self {
        Self {
            held: None,
            conn,
            pool: pool.clone(),
        }
    }
}

/// Record `conn`, a connection of `home`, in the pass this task runs.
/// `None` outside a pass.
async fn hold_in_pass(
    home: BackendHome,
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Option<HeldBackend>> {
    #[derive(diesel::QueryableByName)]
    struct Backend {
        #[diesel(sql_type = Integer)]
        pid: i32,
    }
    let Ok(backends) = PASS_SCOPE.try_with(|scope| std::sync::Arc::clone(&scope.backends)) else {
        return Ok(None);
    };
    let rows: Vec<Backend> = diesel::sql_query("SELECT pg_backend_pid() AS pid")
        .load(conn)
        .await
        .map_err(database_error)?;
    Ok(<[Backend]>::first(&rows).map(|row| backends.hold(home, row.pid)))
}

/// A connection's membership in a fenced pass, from
/// [`join_fenced_pass`]. Dropping it ends the membership.
pub struct PassMember {
    // Only its drop is read.
    #[allow(dead_code)]
    held: Option<HeldBackend>,
}

/// Record `conn`, a connection of `pool`, in the pass this task runs
/// (issue #1823).
///
/// A loop that checks out before it takes its fence calls this first
/// inside the pass. A lost guard then ends the connection's backend, so
/// a statement it sent cannot commit after a bump. Keep the result until
/// the pass's writes end.
///
/// Outside a pass this records nothing. A failure to read the backend
/// id records nothing and logs a warning. The pass then runs as it did
/// before, with the in-transaction fence checks of its writes.
pub async fn join_fenced_pass(
    pool: &crate::worker::DbPool,
    conn: &mut AsyncPgConnection,
) -> PassMember {
    join_home(BackendHome::Pool(pool.clone()), conn).await
}

/// [`join_fenced_pass`] for `conn`, a connection opened from `dsn`
/// outside any pool (issue #1823).
///
/// A stopped pass ends the backend on a new connection from `dsn`. So
/// the role of `dsn` can end its own backend.
pub async fn join_fenced_pass_direct(dsn: &str, conn: &mut AsyncPgConnection) -> PassMember {
    join_home(BackendHome::Dsn(std::sync::Arc::from(dsn)), conn).await
}

/// Record `conn` in the pass this task runs, and log a failure.
async fn join_home(home: BackendHome, conn: &mut AsyncPgConnection) -> PassMember {
    let held = hold_in_pass(home, conn).await.unwrap_or_else(|error| {
        tracing::warn!(
            error = %error,
            "a connection could not join its DR fence pass"
        );
        None
    });
    PassMember { held }
}

impl std::ops::Deref for FencedConn {
    type Target = AsyncPgConnection;

    fn deref(&self) -> &AsyncPgConnection {
        &self.conn
    }
}

impl std::ops::DerefMut for FencedConn {
    fn deref_mut(&mut self) -> &mut AsyncPgConnection {
        &mut self.conn
    }
}

/// Check out a pooled connection inside a fenced pass (issue #1823).
///
/// The guards of a pass hold a shared pass lock, and a bump needs it
/// exclusive. A checkout that waits on an exhausted pool would hold the
/// bump off without writing. So inside a pass that [`run_fenced_pass`](super::run_fenced_pass)
/// runs under guards, this waits at most [`FENCED_CHECKOUT_BOUND`]. On
/// timeout it abandons the whole pass, so its guards drop. Outside such a
/// pass, it waits as `pool.get()` does.
///
/// # Errors
///
/// The pool's error, or [`crate::error::HarvestError::PoolAcquireTimeout`]
/// when the bound runs out.
pub async fn fenced_checkout(pool: &crate::worker::DbPool) -> HarvestResult<FencedConn> {
    if PASS_SCOPE.try_with(|_| ()).is_err() {
        let conn = pool
            .get()
            .await
            .map_err(|error| crate::error::HarvestError::Database(error.to_string()))?;
        return Ok(FencedConn::outside_pass(pool, conn));
    }
    fenced_acquire(pool, FENCED_CHECKOUT_BOUND).await
}

/// The wait for a checkout bounded by `bound` (issue #1823). Inside a
/// pass that [`run_fenced_pass`](super::run_fenced_pass) runs under guards, the wait is at most
/// [`FENCED_CHECKOUT_BOUND`]. Elsewhere it is `bound`.
#[must_use]
pub fn fenced_wait(bound: std::time::Duration) -> std::time::Duration {
    if PASS_SCOPE.try_with(|_| ()).is_ok() {
        bound.min(FENCED_CHECKOUT_BOUND)
    } else {
        bound
    }
}

/// Abandon the fenced pass this task runs, if any (issue #1823). A
/// checkout that gave up calls it, so the pass's guards drop. See
/// [`fenced_checkout`].
pub fn abandon_fenced_pass() {
    let _ = PASS_SCOPE.try_with(|scope| scope.abandon.cancel());
}

/// A fence-aware [`crate::pool::acquire`] (issue #1823).
///
/// It waits at most [`fenced_wait`] of `bound`. Inside a fenced pass, a
/// failed checkout abandons the pass. Outside one, it is
/// [`crate::pool::acquire`].
///
/// # Errors
///
/// As [`crate::pool::acquire`].
pub async fn fenced_acquire(
    pool: &crate::worker::DbPool,
    bound: std::time::Duration,
) -> HarvestResult<FencedConn> {
    match crate::pool::acquire(pool, fenced_wait(bound)).await {
        Ok(conn) => FencedConn::in_pass(pool, conn).await,
        Err(error) => {
            abandon_fenced_pass();
            Err(error)
        }
    }
}
/// A fence-aware [`crate::pool::acquire_with_retries`] (issue #1823).
///
/// Inside a fenced pass, retries would hold a bump off. So the pass
/// makes one [`fenced_acquire`] try within [`crate::pool::acquire_bound`],
/// and a failed try abandons it. Outside a pass, this is
/// [`crate::pool::acquire_with_retries`].
///
/// # Errors
///
/// As [`fenced_acquire`] in a pass, and as
/// [`crate::pool::acquire_with_retries`] outside one.
pub async fn fenced_acquire_with_retries(
    pool: &crate::worker::DbPool,
    attempts: u32,
) -> HarvestResult<FencedConn> {
    if PASS_SCOPE.try_with(|_| ()).is_ok() {
        return fenced_acquire(pool, crate::pool::acquire_bound(pool)).await;
    }
    let conn = crate::pool::acquire_with_retries(pool, attempts).await?;
    Ok(FencedConn::outside_pass(pool, conn))
}

/// The wait of a [`fenced_get_within`] checkout ran out (issue #1823).
#[derive(Debug, Clone, Copy)]
pub struct CheckoutElapsed;

/// A fence-aware `tokio::time::timeout(bound, pool.get())` (issue
/// #1823).
///
/// The result has the same shape, so a caller keeps its match arms. It
/// is [`fenced_acquire`]: inside a fenced pass the wait is at most
/// [`FENCED_CHECKOUT_BOUND`], a failed checkout abandons the pass, and
/// the pass records the backend.
///
/// # Errors
///
/// [`CheckoutElapsed`] when the bound runs out. The inner error is any
/// other pool error.
pub async fn fenced_get_within(
    pool: &crate::worker::DbPool,
    bound: std::time::Duration,
) -> Result<HarvestResult<FencedConn>, CheckoutElapsed> {
    match fenced_acquire(pool, bound).await {
        Ok(conn) => Ok(Ok(conn)),
        Err(crate::error::HarvestError::PoolAcquireTimeout { .. }) => Err(CheckoutElapsed),
        Err(error) => Ok(Err(error)),
    }
}
